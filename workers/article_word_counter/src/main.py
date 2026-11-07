import logging
import os
import signal
import sys
import threading
from zlib import crc32

from common import middleware
from common.protocol import partial_results
from common.utils.logger import setup_logging

MOM_HOST = os.getenv("MOM_HOST", "localhost")
ARTICLE_WC_CONTROL_EXCHANGE = os.getenv("ARTICLE_WC_CONTROL_EXCHANGE", "control_ex")
INPUT_QUEUE = os.getenv("INPUT_QUEUE", "article_words_queue")
AGGREGATION_AMOUNT = int(os.getenv("AGGREGATION_AMOUNT", "2"))
AGGREGATION_PREFIX = os.getenv("AGGREGATION_PREFIX", "mean_aggregation")
BATCH_SIZE = int(
    os.getenv("ARTICLE_WORD_COUNTER_BATCH_SIZE", os.getenv("BATCH_SIZE", "100"))
)
WORD_CLEANER_AMOUNT = int(os.getenv("WORD_CLEANER_AMOUNT", "1"))

setup_logging()


class ArticleWordCounter:
    def __init__(self, output_queue=None, eof_exchange=None, eof_publisher=None, input_queue=None):
        if BATCH_SIZE < 1:
            raise ValueError("ARTICLE_WORD_COUNTER_BATCH_SIZE must be greater than zero")
        self.eof_pending = {}
        self.eof_seen = {}
        self.lock = threading.Lock()

        self.eof_exchange = eof_exchange or middleware.MessageMiddlewareExchangeRabbitMQ(MOM_HOST, ARTICLE_WC_CONTROL_EXCHANGE, ["eof"])
        self.eof_publisher = eof_publisher or middleware.MessageMiddlewareExchangeRabbitMQ(MOM_HOST, ARTICLE_WC_CONTROL_EXCHANGE, ["eof"])

        self.input_queue = input_queue or middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, INPUT_QUEUE)
        if output_queue is not None:
            self.data_output_exchange = [output_queue]
        else:
            self.data_output_exchange = []
            for i in range(AGGREGATION_AMOUNT):
                self.data_output_exchange.append(middleware.MessageMiddlewareExchangeRabbitMQ(MOM_HOST, AGGREGATION_PREFIX, [f"{AGGREGATION_PREFIX}_{i}"]))

        self.batches = {}

    def _process_data(self, cleaned):
        record = partial_results.ArticleWordCount(
            cleaned.client, cleaned.url, len(set(cleaned.words)), cleaned.year
        )
        self.batches.setdefault(cleaned.client, []).append(record)
        if len(self.batches[cleaned.client]) >= BATCH_SIZE:
            self._flush_batch(cleaned.client)

    def _process_eof(self, result):
        client_id = result.client
        self._flush_batch(client_id)                          # resto del batch pendiente
        target = crc32(client_id.encode("utf-8")) % AGGREGATION_AMOUNT
        self.data_output_exchange[target].send(result.to_tlv())  # EOF SOLO a su réplica
        self.batches.pop(client_id, None)

    def _flush_batch(self, client_id):
        batch = self.batches.get(client_id, [])
        if not batch:
            return
        target = crc32(client_id.encode("utf-8")) % AGGREGATION_AMOUNT
        self.data_output_exchange[target].send(
            partial_results.BatchResult(client_id, batch).to_tlv()
        )
        self.batches[client_id] = []

    def _drain_closing(self):
        with self.lock:
            for c_id in list(self.eof_pending):
                self.eof_seen[c_id] = self.eof_seen.get(c_id, 0) + self.eof_pending[c_id]
            self.eof_pending.clear()
            for c_id in [c for c, n in self.eof_seen.items() if n >= WORD_CLEANER_AMOUNT]:
                self._process_eof(partial_results.EofResult(c_id))
                del self.eof_seen[c_id]

    def process_data_message(self, body, ack, nack):
        try:
            result = partial_results.from_bytes(body)
        except ValueError as e:
            logging.error(f"[ARTICLE_WC] Error parsing message: {e}")
            nack()
            return

        if isinstance(result, partial_results.EofResult):
            logging.info(f"[ARTICLE_WC] Received EOF for client {result.client}")
            self.eof_publisher.send(result.to_tlv())

        elif isinstance(result, partial_results.BatchResult):
            logging.info(f"[ARTICLE_WC] Received BatchResult with {len(result.results)} items for client {result.client}")
            for item in result.results:
                self._process_data(item)

        elif isinstance(result, partial_results.CleanedWords):
            self._process_data(result)

        else:
            logging.error(f"[ARTICLE_WC] Unknown message type: {type(result)}")
            nack()
            return

        self._drain_closing()
        ack()

    def eof_receiver(self, body, ack, nack):
        try:
            result = partial_results.EofResult.from_bytes(body)
        except ValueError as e:
            logging.error(f"[ARTICLE_WC] Error parsing message: {e}")
            nack()
            return

        with self.lock:
            self.eof_pending[result.client] = self.eof_pending.get(result.client, 0) + 1
            self.input_queue.connection.add_callback_threadsafe(self._drain_closing)

        ack()

    def handle_sigterm(self, signum, frame):
        logging.info(f"[ARTICLE_WC] Señal {signum} recibida...")
        self.input_queue.connection.add_callback_threadsafe(self.input_queue.stop_consuming)
        self.eof_exchange.connection.add_callback_threadsafe(self.eof_exchange.stop_consuming)

    def start(self):
        t = threading.Thread(
            target=self.eof_exchange.start_consuming,
            args=(self.eof_receiver,),
        )
        t.start()
        try:
            self.input_queue.start_consuming(self.process_data_message)
        finally:
            self.eof_exchange.stop_consuming()
            t.join()
            self.input_queue.close()
            self.eof_exchange.close()
            self.eof_publisher.close()
            for e in self.data_output_exchange:
                e.close()

def main():
    logging.basicConfig(level=logging.INFO)
    logging.info("[ARTICLE_WC] Iniciado correctamente. Esperando conexiones/mensajes...")

    article_word_counter = ArticleWordCounter()
    signal.signal(signal.SIGTERM, article_word_counter.handle_sigterm)
    signal.signal(signal.SIGINT, article_word_counter.handle_sigterm)

    article_word_counter.start()

    logging.info("[ARTICLE_WC] Proceso finalizado.")
    sys.exit(0)

if __name__ == "__main__":
    main()

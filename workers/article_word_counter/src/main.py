import logging
import signal
import sys
from common import middleware
import os
from common.protocol import partial_results
from common.utils.eof_token import EofTokenBarrier
from zlib import crc32
from common.utils.logger import setup_logging

MOM_HOST = os.getenv("MOM_HOST", "localhost")
INPUT_QUEUE = os.getenv("INPUT_QUEUE", "article_words_queue")
AGGREGATION_AMOUNT = int(os.getenv("AGGREGATION_AMOUNT", "2"))
AGGREGATION_PREFIX = os.getenv("AGGREGATION_PREFIX", "mean_aggregation")
BATCH_SIZE = int(
    os.getenv("ARTICLE_WORD_COUNTER_BATCH_SIZE", os.getenv("BATCH_SIZE", "100"))
)
WORD_CLEANER_AMOUNT = int(os.getenv("WORD_CLEANER_AMOUNT", "1"))
ARTICLE_WORD_COUNTER_AMOUNT = int(os.getenv("ARTICLE_WORD_COUNTER_AMOUNT", "1"))
ID = int(os.getenv("ID", "0"))

class ArticleWordCounter:
    def __init__(self, output_queue=None, input_queue=None):
        if BATCH_SIZE < 1:
            raise ValueError("ARTICLE_WORD_COUNTER_BATCH_SIZE must be greater than zero")
        self.input_queue = input_queue or middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, INPUT_QUEUE)
        self.eof_barrier = EofTokenBarrier(ID, ARTICLE_WORD_COUNTER_AMOUNT, WORD_CLEANER_AMOUNT, self.input_queue)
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

    def _process_eof(self, client_id):
        self._flush_batch(client_id)                          # resto del batch pendiente
        target = crc32(client_id.encode("utf-8")) % AGGREGATION_AMOUNT
        eof = partial_results.EofResult(client_id).to_tlv()
        self.data_output_exchange[target].send(eof)           # EOF SOLO a su réplica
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

    def process_data_message(self, body, ack, nack):
        try:
            result = partial_results.from_bytes(body)
        except ValueError as e:
            logging.error(f"Error parsing message: {e}")
            nack()
            return

        if isinstance(result, partial_results.EofResult):
            logging.info("Received EOF token")
            self.eof_barrier.on_token(result, self._process_eof)

        elif isinstance(result, partial_results.BatchResult):
            logging.info("Received cleaned words")
            for item in result.results:
                self._process_data(item)

        elif isinstance(result, partial_results.CleanedWords):
            self._process_data(result)

        else:
            logging.error(f"Unknown message type: {type(result)}")
            nack()
            return

        ack()

    def handle_sigterm(self, signum, frame):
        logging.info(f"[ARTICLE_WC] Señal {signum} recibida...")
        self.input_queue.add_callback_threadsafe(self.input_queue.stop_consuming)

    def start(self):
        try:
            self.input_queue.start_consuming(self.process_data_message)
        finally:
            self.input_queue.close()
            for e in self.data_output_exchange:
                e.close()

def main():
    setup_logging()
    logging.info("[ARTICLE_WC] Iniciado correctamente. Esperando conexiones/mensajes...")

    article_word_counter = ArticleWordCounter()
    signal.signal(signal.SIGTERM, article_word_counter.handle_sigterm)
    signal.signal(signal.SIGINT, article_word_counter.handle_sigterm)

    article_word_counter.start()

    logging.info("[ARTICLE_WC] Proceso finalizado.")
    sys.exit(0)

if __name__ == "__main__":
    main()

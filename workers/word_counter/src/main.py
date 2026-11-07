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
WORD_COUNTER_CONTROL_EXCHANGE = os.getenv("WORD_COUNTER_CONTROL_EXCHANGE", "control_ex")
INPUT_QUEUE = os.getenv("INPUT_QUEUE", "words_queue")
AGGREGATION_AMOUNT = int(os.getenv("AGGREGATION_AMOUNT", "2"))
AGGREGATION_PREFIX = os.getenv("AGGREGATION_PREFIX", "count_aggregation")
BATCH_SIZE = int(os.getenv("WORD_COUNTER_BATCH_SIZE", "100"))
WORD_CLEANER_AMOUNT = int(os.getenv("WORD_CLEANER_AMOUNT", "1"))

setup_logging()


class WordCounter:
    def __init__(self, output_queue=None, eof_exchange=None, eof_publisher=None, input_queue=None):
        if BATCH_SIZE < 1:
            raise ValueError("WORD_COUNTER_BATCH_SIZE must be greater than zero")
        self.eof_pending = {}
        self.eof_seen = {}
        self.lock = threading.Lock()

        self.eof_exchange = eof_exchange or middleware.MessageMiddlewareExchangeRabbitMQ(MOM_HOST, WORD_COUNTER_CONTROL_EXCHANGE, ["eof"])
        self.eof_publisher = eof_publisher or middleware.MessageMiddlewareExchangeRabbitMQ(MOM_HOST, WORD_COUNTER_CONTROL_EXCHANGE, ["eof"])

        self.input_queue = input_queue or middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, INPUT_QUEUE)
        if output_queue is not None:
            self.data_output_exchange = [output_queue]
        else:
            self.data_output_exchange = []
            for i in range(AGGREGATION_AMOUNT):
                self.data_output_exchange.append(middleware.MessageMiddlewareExchangeRabbitMQ(MOM_HOST, AGGREGATION_PREFIX, [f"{AGGREGATION_PREFIX}_{i}"]))

        self.amount_by_word = {}


    def _process_data(self, cleaned):
        for word in set(cleaned.words):
            key = (cleaned.client, word)
            self.amount_by_word[key] = self.amount_by_word.get(
                key, partial_results.WordCount(cleaned.client, word, 0)
            ) + partial_results.WordCount(cleaned.client, word, 1, {cleaned.in_language: 1})

    def _process_eof(self, result):
        client_id = result.client
        logging.info(f"[WORD_COUNTER] Broadcasting EOF for client {client_id}")
        items_by_target = {}
        for (c_id, word), final_word_item in self.amount_by_word.items():
            if c_id != client_id:
                continue
            target = crc32(word.encode("utf-8")) % len(self.data_output_exchange)
            items_by_target.setdefault(target, []).append(final_word_item)

        for target, items in items_by_target.items():
            for offset in range(0, len(items), BATCH_SIZE):
                batch = partial_results.BatchResult(
                    client_id, items[offset : offset + BATCH_SIZE]
                )
                self.data_output_exchange[target].send(batch.to_tlv())

        # After sending all client_id's data, delete it
        finished_keys = [k for k in self.amount_by_word if k[0] == client_id]
        for k in finished_keys:
            del self.amount_by_word[k]

        logging.info(f"[WORD_COUNTER] Broadcasting EOF message for client {client_id}")
        for data_output_exchange in self.data_output_exchange:
            data_output_exchange.send(result.to_tlv())

    def process_data_message(self, body, ack, nack):
        try:
            result = partial_results.from_bytes(body)
        except ValueError as e:
            logging.error(f"[WORD_COUNTER] Error parsing message: {e}")
            nack()
            return

        if isinstance(result, partial_results.EofResult):
            logging.info(f"[WORD_COUNTER] Received EOF for client {result.client}")
            self.eof_publisher.send(result.to_tlv())

        elif isinstance(result, partial_results.BatchResult):
            logging.info(f"[WORD_COUNTER] Received BatchResult with {len(result.results)} items for client {result.client}")
            for item in result.results:
                self._process_data(item)
        elif isinstance(result, partial_results.CleanedWords):
            self._process_data(result)
        else:
            logging.error(f"[WORD_COUNTER] Unknown message type: {type(result)}")
            nack()
            return

        self._drain_closing()
        ack()

    def _drain_closing(self):
        with self.lock:
            for c_id, n in self.eof_pending.items():
                self.eof_seen[c_id] = self.eof_seen.get(c_id, 0) + n
            self.eof_pending.clear()
            for c_id in [c for c, n in self.eof_seen.items() if n >= WORD_CLEANER_AMOUNT]:
                self._process_eof(partial_results.EofResult(c_id))
                del self.eof_seen[c_id]

    def eof_receiver(self, body, ack, nack):
        try:
            result = partial_results.EofResult.from_bytes(body)
        except ValueError as e:
            logging.error(f"[WORD_COUNTER] Error parsing message: {e}")
            nack()
            return

        with self.lock:
            self.eof_pending[result.client] = self.eof_pending.get(result.client, 0) + 1
            self.input_queue.connection.add_callback_threadsafe(self._drain_closing)
        ack()


    def handle_sigterm(self, signum, frame):
        """Captura SIGTERM/SIGINT para un Graceful Quit."""
        logging.info(f"[WORD_COUNTER] Señal {signum} recibida. Deteniendo servicios...")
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
    logging.info("[WORD_COUNTER] Iniciado correctamente. Esperando conexiones/mensajes...")

    word_counter = WordCounter()
    signal.signal(signal.SIGTERM, word_counter.handle_sigterm)
    signal.signal(signal.SIGINT, word_counter.handle_sigterm)

    word_counter.start()

    logging.info("[WORD_COUNTER] Proceso finalizado.")
    sys.exit(0)



if __name__ == "__main__":
    main()

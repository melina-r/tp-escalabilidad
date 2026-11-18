import logging
import os
import signal
import sys
from zlib import crc32

from common import middleware
from common.protocol import partial_results
from common.utils.eof_token import EofTokenBarrier
from common.utils.logger import setup_logging

MOM_HOST = os.getenv("MOM_HOST", "localhost")
INPUT_QUEUE = os.getenv("INPUT_QUEUE", "words_queue")
AGGREGATION_AMOUNT = int(os.getenv("AGGREGATION_AMOUNT", "2"))
AGGREGATION_PREFIX = os.getenv("AGGREGATION_PREFIX", "count_aggregation")
BATCH_SIZE = int(os.getenv("WORD_COUNTER_BATCH_SIZE", "100"))
WORD_CLEANER_AMOUNT = int(os.getenv("WORD_CLEANER_AMOUNT", "1"))
WORD_COUNTER_AMOUNT = int(os.getenv("WORD_COUNTER_AMOUNT", "1"))
ID = int(os.getenv("ID", "0"))

class WordCounter:
    def __init__(self, output_queue=None, input_queue=None):
        if BATCH_SIZE < 1:
            raise ValueError("WORD_COUNTER_BATCH_SIZE must be greater than zero")
        self.input_queue = input_queue or middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, INPUT_QUEUE)
        self.eof_barrier = EofTokenBarrier(ID, WORD_COUNTER_AMOUNT, WORD_CLEANER_AMOUNT, self.input_queue)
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

    def _process_eof(self, client_id):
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
        eof = partial_results.EofResult(client_id).to_tlv()
        for data_output_exchange in self.data_output_exchange:
            data_output_exchange.send(eof)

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
        """Captura SIGTERM/SIGINT para un Graceful Quit."""
        logging.info(f"[WORD_COUNTER] Señal {signum} recibida. Deteniendo servicios...")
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
    logging.info("[WORD_COUNTER] Iniciado correctamente. Esperando conexiones/mensajes...")

    word_counter = WordCounter()
    signal.signal(signal.SIGTERM, word_counter.handle_sigterm)
    signal.signal(signal.SIGINT, word_counter.handle_sigterm)

    word_counter.start()

    logging.info("[WORD_COUNTER] Proceso finalizado.")
    sys.exit(0)



if __name__ == "__main__":
    main()

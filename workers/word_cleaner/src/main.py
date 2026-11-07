import logging
import os
import re
import signal
import sys
import threading

from nltk.corpus import stopwords

from common import middleware
from common.protocol import partial_results
from common.utils.logger import setup_logging

MOM_HOST = os.getenv("MOM_HOST", "localhost")
INPUT_QUEUE = os.getenv("INPUT_QUEUE", "cleaner_input_queue")
OUTPUT_WORDS_QUEUE = os.getenv("OUTPUT_WORDS_QUEUE", "words_queue")
OUTPUT_ARTICLES_QUEUE = os.getenv("OUTPUT_ARTICLES_QUEUE", "articles_queue")
BATCH_SIZE = int(os.getenv("CLEANER_BATCH_SIZE", "20"))
# From the notebook
WORD_PATTERN = re.compile(r'\b\w+\b')
NUMBER_PATTERN = re.compile(r'[+-]?((\d+\.?\d*)|(\.\d+))')
STOP_WORDS = set(stopwords.words('english')) | set(stopwords.words('french'))
CLEANER_CONTROL_EXCHANGE = os.getenv("CLEANER_CONTROL_EXCHANGE", "cleaner_control_exchange")
UPSTREAM_AMOUNT = int(os.getenv("UPSTREAM_AMOUNT", "4"))

setup_logging()


def extract_non_stopwords(abstract):
    words = WORD_PATTERN.findall(abstract.lower())
    return [w for w in words if w not in STOP_WORDS and not NUMBER_PATTERN.fullmatch(w)]

class WordCleaner:
    def __init__(self, input_queue=None, output_word_counter=None, output_article_counter=None, eof_exchange=None, eof_publisher=None):
        self.input_queue =  middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, INPUT_QUEUE) if input_queue is None else input_queue
        self.output_word_counter = middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_WORDS_QUEUE) if output_word_counter is None else output_word_counter
        self.output_article_counter = middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_ARTICLES_QUEUE) if output_article_counter is None else output_article_counter
        self.batches = {}
        self.eof_exchange = eof_exchange or middleware.MessageMiddlewareExchangeRabbitMQ(MOM_HOST, CLEANER_CONTROL_EXCHANGE, ["eof"])
        self.eof_publisher = eof_publisher or middleware.MessageMiddlewareExchangeRabbitMQ(MOM_HOST, CLEANER_CONTROL_EXCHANGE, ["eof"])
        self.eof_pending = {}
        self.eof_seen= {}
        self.lock = threading.Lock()

    def _queue_results(self, result):
        batch = self.batches.setdefault(result.client, [])
        batch.append(result)
        if len(batch) >= BATCH_SIZE:
            self.flush(result.client)

    def flush(self, client_id):
        batch = self.batches.get(client_id, [])
        if batch:
            payload = partial_results.BatchResult(client_id, batch).to_tlv()
            self.output_word_counter.send(payload)
            self.output_article_counter.send(payload)
            self.batches[client_id] = []

    def process_data_message(self, body, ack, nack):
        try:
            result = partial_results.from_bytes(body)
        except ValueError as e:
            logging.error(f"[WORD_CLEANER] Error parsing message: {e}")
            nack()
            return

        articles = []
        if isinstance(result, partial_results.EofResult):
            logging.info(f"[WORD_CLEANER] Received EOF for client {result.client}")
            self.eof_publisher.send(result.to_tlv())
        elif isinstance(result, partial_results.Article):
            articles = [result]
        elif isinstance(result, partial_results.BatchResult):
            articles = result.results
        else:
            logging.error(f"[WORD_CLEANER] Unexpected result type: {type(result)}")
            nack()
            return

        for article in articles:
            if article.in_language not in ["en", "fr"]:
                ack()
                return
            if article.abstract:
                year = int(article.date_modified.split('-')[0])
                words = extract_non_stopwords(article.abstract)
                out = partial_results.CleanedWords(
                    article.client, article.in_language, article.url, year, words
                )
                self._queue_results(out)

        ack()

    def _drain_eof(self):
        with self.lock:
            for c_id, n in self.eof_pending.items():
                self.eof_seen[c_id] = self.eof_seen.get(c_id, 0) + n
            self.eof_pending.clear()
            for c_id in [c for c, n in self.eof_seen.items() if n >= UPSTREAM_AMOUNT]:
                del self.eof_seen[c_id]
                self._forward_eof(partial_results.EofResult(c_id))

    def eof_receiver(self, body, ack, nack):
        try:
            result = partial_results.from_bytes(body)
            with self.lock:
                self.eof_pending[result.client] = self.eof_pending.get(result.client, 0) + 1
                self.input_queue.connection.add_callback_threadsafe(self._drain_eof)
            ack()
        except ValueError as e:
            logging.error(f"[WORD_CLEANER] Error parsing message: {e}")
            nack()
            return

    def _forward_eof(self, result):
        logging.info(f"Forwarding EOF for client {result.client}")
        self.flush(result.client)
        self.output_article_counter.send(result.to_tlv())
        self.output_word_counter.send(result.to_tlv())

    def handle_sigterm(self, signum, frame):
        """Captura SIGTERM/SIGINT para un Graceful Quit."""
        logging.info(f"[WORD_CLEANER] Señal {signum} recibida. Deteniendo servicios...")

        self.input_queue.connection.add_callback_threadsafe(self.input_queue.stop_consuming)
        self.eof_exchange.connection.add_callback_threadsafe(self.eof_exchange.stop_consuming)

    def _service_publishers(self):
        for publisher in (self.eof_publisher,):
            try:
                publisher.process_data_events()
            except Exception as e:
                logging.error(f"Error processing data event: {e}")
        try:
            self.input_queue.call_later(1.0, self._service_publishers)
        except Exception as e:
            logging.error(f"Error calling later: {e}")
            pass

    def start(self):
        t = threading.Thread(
            target=self.eof_exchange.start_consuming,
            args=(self.eof_receiver,)
        )
        t.start()
        try:
            self.input_queue.call_later(0.1, self._service_publishers)
            self.input_queue.start_consuming(self.process_data_message)

        finally:
            self.eof_exchange.stop_consuming()
            t.join()
            self.input_queue.close()
            self.eof_exchange.close()
            self.eof_publisher.close()
            self.output_word_counter.close()
            self.output_article_counter.close()



def main():
    logging.basicConfig(level=logging.INFO)
    logging.info("[WORD_CLEANER] Iniciado correctamente. Esperando conexiones/mensajes...")
    cleaner = WordCleaner()
    signal.signal(signal.SIGTERM, cleaner.handle_sigterm)
    signal.signal(signal.SIGINT, cleaner.handle_sigterm)

    cleaner.start()

    logging.info("[WORD_CLEANER] Proceso finalizado.")
    sys.exit(0)

if __name__ == "__main__":
    main()

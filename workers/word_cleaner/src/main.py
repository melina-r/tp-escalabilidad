import logging
import os
import re
import signal
import sys

from nltk.corpus import stopwords

from common.middleware.middleware_rabbitmq import MessageMiddlewareQueueRabbitMQ
from common.protocol import partial_results

MOM_HOST = os.getenv("MOM_HOST", "localhost")
INPUT_QUEUE = os.getenv("INPUT_QUEUE", "cleaner_input_queue")
OUTPUT_WORDS_QUEUE = os.getenv("OUTPUT_WORDS_QUEUE", "words_queue")
OUTPUT_ARTICLES_QUEUE = os.getenv("OUTPUT_ARTICLES_QUEUE", "article_words_queue")

# From the notebook
WORD_REGEX = r'\b\w+\b'
NUMBER_REGEX = r'[+-]?((\d+\.?\d*)|(\.\d+))'
STOP_WORDS = set(stopwords.words('english')) | set(stopwords.words('french'))

def extract_non_stopwords(abstract):
    words = re.findall(WORD_REGEX, abstract.lower())
    return [w for w in words if w not in STOP_WORDS and not re.fullmatch(NUMBER_REGEX, w)]


class WordCleaner:
    def __init__(self, input_queue=None, output_word_counter=None, output_article_counter=None):
        # Data queues
        self.input_queue = input_queue or MessageMiddlewareQueueRabbitMQ(MOM_HOST, INPUT_QUEUE)
        self.output_word_counter = output_word_counter or MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_WORDS_QUEUE)
        self.output_article_counter = output_article_counter or MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_ARTICLES_QUEUE)
        self.shutdown = False


    def _send(self, message):
        self.output_word_counter.send(message)
        self.output_article_counter.send(message)


    def process_data_message(self, body, ack, nack):
        try:
            result = partial_results.from_bytes(body)
        except ValueError as e:
            logging.error(f"Error parsing message: {e}")
            nack()
            return

        if isinstance(result, partial_results.EofResult):
            self._send(result.to_tlv())
            ack()
            return
        elif isinstance(result, partial_results.Article):
            article = result
            if article.in_language not in ["en", "fr"]:
                ack()
                return
            if article.abstract:
                year = int(article.date_modified.split('-')[0])
                words = extract_non_stopwords(article.abstract)
                out = partial_results.CleanedWords(
                    article.client, article.in_language, article.url, year, words
                )
                self._send(out.to_tlv())
        ack()


    def start(self):
        try:
            self.input_queue.start_consuming(self.process_data_message)
        finally:
            self.input_queue.close()
            self.output_word_counter.close()
            self.output_article_counter.close()

    def stop(self):
        if self.shutdown:
            return
        self.shutdown = True
        try:
            self.input_queue.stop_consuming()
        finally:
            self.input_queue.close()
            self.output_word_counter.close()
            self.output_article_counter.close()

    def handle_sigterm(self, signum, frame):
        logging.info(f"[WORD_CLEANER] Señal {signum} recibida. Deteniendo servicios...")
        self.stop()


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

import logging
import signal
import sys
import os
import re

from nltk.corpus import stopwords

from common import middleware
from common.protocol import internal_protocol as internal

MOM_HOST = os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]
OUTPUT_WORDS_QUEUE = os.environ["OUTPUT_WORDS_QUEUE"]
OUTPUT_ARTICLES_QUEUE = os.environ["OUTPUT_ARTICLES_QUEUE"]

# From the notebook
WORD_REGEX = r'\b\w+\b'
NUMBER_REGEX = r'[+-]?((\d+\.?\d*)|(\.\d+))'
STOP_WORDS = set(stopwords.words('english')) | set(stopwords.words('french'))

def extract_non_stopwords(abstract):
    words = re.findall(WORD_REGEX, abstract.lower())
    return [w for w in words if w not in STOP_WORDS and not re.fullmatch(NUMBER_REGEX, w)]

class WordCleaner:
    def __init__(self):
        self.input_queue = middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, INPUT_QUEUE)
        self.output_word_counter = middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_WORDS_QUEUE)
        self.output_article_counter = middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_ARTICLES_QUEUE)

    def _send(self, message):
        self.output_word_counter.send(message)
        self.output_article_counter.send(message)

    def process_data_message(self, message, ack, nack):
        fields = internal.deserialize(message)
        if len(fields) == 1:
            self._process_eof(fields)
        else:
            uuid, url, title, lang, timestamp, abstract = fields
            if abstract:
                words = extract_non_stopwords(abstract)
                body = [
                    uuid, 
                    (internal.FieldType.Lang, lang),
                    (internal.FieldType.Url, url),
                    (internal.FieldType.Timestamp, timestamp),
                    *[(internal.FieldType.Word, word) for word in words],
                ]
                self._send(internal.serialize(body))
        ack()

    def _process_eof(self, fields):
        logging.info("Received EOF")
        self._send(internal.serialize(fields))

    def handle_sigterm(self, signum, frame):
        """Captura SIGTERM/SIGINT para un Graceful Quit."""
        logging.info(f"[WORD_CLEANER] Señal {signum} recibida. Deteniendo servicios...")

        self.input_queue.connection.add_callback_threadsafe(self.input_queue.stop_consuming)
    
    def start(self):
        self.input_queue.start_consuming(self.process_data_message)
        self.input_queue.close()
        self.output_word_counter.close()
        self.output_article_counter.close()

def main():
    logging.basicConfig(level=logging.INFO)
    logging.info("[WORD_CLEANER] Iniciado correctamente. Esperando conexiones/mensajes...")
    cleaner = WordCleaner()
    signal.signal(signal.SIGTERM, cleaner.handle_sigterm)

    cleaner.start()

    logging.info("[WORD_CLEANER] Proceso finalizado.")
    sys.exit(0)

if __name__ == "__main__":
    main()

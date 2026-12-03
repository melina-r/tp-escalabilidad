import logging
import os
import re
import signal
import sys

from nltk.corpus import stopwords

from common import middleware
from common.protocol import partial_results
from common.utils import heartbeat
from common.utils.eof_token import EofTokenBarrier
from common.utils.logger import setup_logging

MOM_HOST = os.getenv("MOM_HOST", "localhost")
INPUT_QUEUE = os.getenv("INPUT_QUEUE", "cleaner_input_queue")
OUTPUT_WORDS_QUEUE = os.getenv("OUTPUT_WORDS_QUEUE", "words_queue")
OUTPUT_ARTICLES_QUEUE = os.getenv("OUTPUT_ARTICLES_QUEUE", "articles_queue")
BATCH_SIZE = int(os.getenv("CLEANER_BATCH_SIZE", "100"))
# From the notebook
WORD_PATTERN = re.compile(r"\b\w+\b")
NUMBER_PATTERN = re.compile(r"[+-]?((\d+\.?\d*)|(\.\d+))")
STOP_WORDS = set(stopwords.words("english")) | set(stopwords.words("french"))
UPSTREAM_AMOUNT = int(os.getenv("UPSTREAM_AMOUNT", "4"))
WORD_CLEANER_AMOUNT = int(os.getenv("WORD_CLEANER_AMOUNT", "1"))
ID = int(os.getenv("ID", "0"))


def extract_non_stopwords(abstract):
    words = WORD_PATTERN.findall(abstract.lower())
    return [w for w in words if w not in STOP_WORDS and not NUMBER_PATTERN.fullmatch(w)]


class WordCleaner:
    def __init__(
        self, input_queue=None, output_word_counter=None, output_article_counter=None
    ):
        self.input_queue = (
            middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, INPUT_QUEUE)
            if input_queue is None
            else input_queue
        )
        self.output_word_counter = (
            middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_WORDS_QUEUE)
            if output_word_counter is None
            else output_word_counter
        )
        self.output_article_counter = (
            middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_ARTICLES_QUEUE)
            if output_article_counter is None
            else output_article_counter
        )
        self.eof_barrier = EofTokenBarrier(
            ID, WORD_CLEANER_AMOUNT, UPSTREAM_AMOUNT, self.input_queue
        )
        self._emitted = {}

    def process_data_message(self, body, ack, nack):
        try:
            result = partial_results.from_bytes(body)
        except ValueError as e:
            logging.error(f"Error parsing message: {e}")
            ack()
            return

        if isinstance(result, partial_results.ClientAborted):
            self._emitted.pop(result.client, None)
            self.eof_barrier.on_abort(result, self._forward_abort)
            ack()
            return

        if self.eof_barrier.is_aborted(result.client):
            ack()
            return

        if isinstance(result, partial_results.EofResult):
            logging.info("Received EOF token")
            self.eof_barrier.on_token(result, self._forward_eof)
        elif isinstance(result, partial_results.BatchResult):
            outs = []
            for article in result.results:
                if not isinstance(article, partial_results.Article):
                    continue
                if article.in_language not in ["en", "fr"] or not article.abstract:
                    continue
                year = int(article.date_modified.split("-")[0])
                words = extract_non_stopwords(article.abstract)
                out = partial_results.CleanedWords(
                    article.client, article.in_language, article.url, year, words
                )
                outs.append(out)
            if outs:
                batch_id = f"{result.batch_id}.0"
                payload = partial_results.BatchResult(
                    result.client, outs, batch_id, emitter_id=ID
                ).to_tlv()
                self.output_word_counter.send(payload)
                self.output_article_counter.send(payload)
                self._emitted.setdefault(result.client, set()).add(batch_id)
        else:
            logging.error(f"Unknown message type: {type(result)}")
            ack()
            return
        ack()

    def _forward_eof(self, client_id):
        n = len(self._emitted.pop(client_id, ()))
        eof = partial_results.EofResult(client_id, emitter_id=ID, emitted=n).to_tlv()
        self.output_article_counter.send(eof)
        self.output_word_counter.send(eof)

    def _forward_abort(self, client_id):
        abort = partial_results.ClientAborted(client_id).to_tlv()
        self.output_article_counter.send(abort)
        self.output_word_counter.send(abort)

    def handle_sigterm(self, signum, frame):
        """Captura SIGTERM/SIGINT para un Graceful Quit."""
        logging.info(f"[WORD_CLEANER] Señal {signum} recibida. Deteniendo servicios...")

        self.input_queue.add_callback_threadsafe(self.input_queue.stop_consuming)

    def start(self):
        try:
            self.input_queue.start_consuming(self.process_data_message)
        finally:
            self.input_queue.close()
            self.output_word_counter.close()
            self.output_article_counter.close()


def main():
    setup_logging()
    logging.info(
        "[WORD_CLEANER] Iniciado correctamente. Esperando conexiones/mensajes..."
    )
    cleaner = WordCleaner()
    signal.signal(signal.SIGTERM, cleaner.handle_sigterm)
    signal.signal(signal.SIGINT, cleaner.handle_sigterm)
    heartbeat.start()
    try:
        cleaner.start()
    finally:
        heartbeat.stop()

    logging.info("[WORD_CLEANER] Proceso finalizado.")
    sys.exit(0)


if __name__ == "__main__":
    main()

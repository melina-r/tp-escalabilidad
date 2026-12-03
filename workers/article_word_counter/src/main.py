import logging
import os
import signal
import sys
from zlib import crc32

from common import middleware
from common.protocol import partial_results
from common.utils import heartbeat
from common.utils.eof_token import EofTokenBarrier
from common.utils.logger import setup_logging

MOM_HOST = os.getenv("MOM_HOST", "localhost")
INPUT_QUEUE = os.getenv("INPUT_QUEUE", "article_words_queue")
AGGREGATION_AMOUNT = int(os.getenv("AGGREGATION_AMOUNT", "2"))
AGGREGATION_PREFIX = os.getenv("AGGREGATION_PREFIX", "mean_aggregation")
WORD_CLEANER_AMOUNT = int(os.getenv("WORD_CLEANER_AMOUNT", "1"))
ARTICLE_WORD_COUNTER_AMOUNT = int(os.getenv("ARTICLE_WORD_COUNTER_AMOUNT", "1"))
ID = int(os.getenv("ID", "0"))


class ArticleWordCounter:
    def __init__(self, output_queue=None, input_queue=None):
        self.input_queue = input_queue or middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, INPUT_QUEUE
        )
        self.eof_barrier = EofTokenBarrier(
            ID, ARTICLE_WORD_COUNTER_AMOUNT, WORD_CLEANER_AMOUNT, self.input_queue
        )
        self._emitted = {}
        if output_queue is not None:
            self.data_output_exchange = [output_queue]
        else:
            self.data_output_exchange = []
            for i in range(AGGREGATION_AMOUNT):
                self.data_output_exchange.append(
                    middleware.MessageMiddlewareExchangeRabbitMQ(
                        MOM_HOST,
                        AGGREGATION_PREFIX,
                        [f"{AGGREGATION_PREFIX}_{i}"],
                        queue_name=f"{AGGREGATION_PREFIX}_{i}",
                    )
                )

    def _process_eof(self, client_id):
        """Procesa un EOF recibido: envía un EOF a la réplica correspondiente y marca al cliente como terminado."""
        target = crc32(client_id.encode("utf-8")) % AGGREGATION_AMOUNT
        counts = self._emitted.pop(client_id, {})
        eof = partial_results.EofResult(
            client_id, emitter_id=ID, emitted=len(counts.get(target, ()))
        ).to_tlv()
        self.data_output_exchange[target].send(eof)  # EOF SOLO a su réplica

    def process_data_message(self, body, ack, nack):
        """Procesa un mensaje recibido de la cola de entrada: descarta inválidos, aplica y persiste válidos."""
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
            self.eof_barrier.on_token(result, self._process_eof)

        elif isinstance(result, partial_results.BatchResult):
            records = [
                partial_results.ArticleWordCount(
                    it.client, it.url, len(set(it.words)), it.year
                )
                for it in result.results
                if isinstance(it, partial_results.CleanedWords)
            ]
            if records:
                target = crc32(result.client.encode("utf-8")) % AGGREGATION_AMOUNT
                batch_id = f"{result.batch_id}.{target}"
                self.data_output_exchange[target].send(
                    partial_results.BatchResult(
                        result.client, records, batch_id, emitter_id=ID
                    ).to_tlv()
                )
                self._emitted.setdefault(result.client, {}).setdefault(
                    target, set()
                ).add(batch_id)

        else:
            logging.error(f"Unknown message type: {type(result)}")
            ack()
            return

        ack()

    def _forward_abort(self, client_id):
        target = crc32(client_id.encode("utf-8")) % AGGREGATION_AMOUNT
        self.data_output_exchange[target].send(
            partial_results.ClientAborted(client_id).to_tlv()
        )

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
    logging.info(
        "[ARTICLE_WC] Iniciado correctamente. Esperando conexiones/mensajes..."
    )
    heartbeat.start()
    try:
        article_word_counter = ArticleWordCounter()
        signal.signal(signal.SIGTERM, article_word_counter.handle_sigterm)
        signal.signal(signal.SIGINT, article_word_counter.handle_sigterm)

        article_word_counter.start()
    finally:
        heartbeat.stop()

    logging.info("[ARTICLE_WC] Proceso finalizado.")
    sys.exit(0)


if __name__ == "__main__":
    main()

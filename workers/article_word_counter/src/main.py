import logging
import os
import signal
import sys
from zlib import crc32

from common import middleware
from common.protocol import partial_results
from common.utils import heartbeat
from common.utils.logger import setup_logging

MOM_HOST = os.getenv("MOM_HOST", "localhost")
INPUT_QUEUE = os.getenv("INPUT_QUEUE", "article_words_queue")
AGGREGATION_AMOUNT = int(os.getenv("AGGREGATION_AMOUNT", "2"))
AGGREGATION_PREFIX = os.getenv("AGGREGATION_PREFIX", "mean_aggregation")


class ArticleWordCounter:
    def __init__(self, output_queue=None, input_queue=None):
        self.input_queue = input_queue or middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, INPUT_QUEUE
        )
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

    def _target(self, client_id):
        """Partición de MeanAggregation que atiende al cliente."""
        return crc32(client_id.encode("utf-8")) % len(self.data_output_exchange)

    def _forward_eof(self, eof_in):
        """Reenvía el EOF a la partición del cliente sin esperar a las otras
        réplicas: la partición cierra cuando juntó `emitted` batches."""
        eof = partial_results.EofResult(
            eof_in.client,
            emitter_id=partial_results.SHARED_EMITTER_ID,
            emitted=eof_in.emitted,
        ).to_tlv()
        self.data_output_exchange[self._target(eof_in.client)].send(eof)

    def process_data_message(self, body, ack, nack):
        """Procesa un mensaje recibido de la cola de entrada: descarta inválidos, aplica y persiste válidos."""
        try:
            result = partial_results.from_bytes(body)
        except ValueError as e:
            logging.error(f"Error parsing message: {e}")
            ack()
            return

        if isinstance(result, partial_results.ClientAborted):
            self._forward_abort(result.client)
        elif isinstance(result, partial_results.EofResult):
            logging.info(f"[ARTICLE_WC] EOF del cliente {result.client}")
            self._forward_eof(result)
        elif isinstance(result, partial_results.BatchResult):
            records = [
                partial_results.ArticleWordCount(
                    it.client, it.url, len(set(it.words)), it.year
                )
                for it in result.results
                if isinstance(it, partial_results.CleanedWords)
            ]
            # Siempre un batch, aunque esté vacío: la partición cuenta uno por
            # cada batch del Gateway.
            target = self._target(result.client)
            self.data_output_exchange[target].send(
                partial_results.BatchResult(
                    result.client,
                    records,
                    f"{result.batch_id}.{target}",
                    emitter_id=partial_results.SHARED_EMITTER_ID,
                ).to_tlv()
            )

        else:
            logging.error(f"Unknown message type: {type(result)}")
            ack()
            return

        ack()

    def _forward_abort(self, client_id):
        self.data_output_exchange[self._target(client_id)].send(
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

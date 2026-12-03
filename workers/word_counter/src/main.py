import logging
import os
import signal
import sys
from zlib import crc32

from common import middleware
from common.protocol import partial_results
<<<<<<< HEAD
=======
from common.utils import heartbeat
from common.utils.eof_token import EofTokenBarrier
>>>>>>> bdac778c50589080c48fab314bd1f2731a8f54d5
from common.utils.logger import setup_logging

MOM_HOST = os.getenv("MOM_HOST", "localhost")
INPUT_QUEUE = os.getenv("INPUT_QUEUE", "words_queue")
AGGREGATION_AMOUNT = int(os.getenv("AGGREGATION_AMOUNT", "2"))
AGGREGATION_PREFIX = os.getenv("AGGREGATION_PREFIX", "count_aggregation")
BATCH_SIZE = int(os.getenv("WORD_COUNTER_BATCH_SIZE", "100"))


class WordCounter:
    def __init__(self, output_queue=None, input_queue=None):
        if BATCH_SIZE < 1:
            raise ValueError("WORD_COUNTER_BATCH_SIZE must be greater than zero")
<<<<<<< HEAD
        self.input_queue = input_queue or middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, INPUT_QUEUE)
=======
        self.input_queue = input_queue or middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, INPUT_QUEUE
        )
        self.eof_barrier = EofTokenBarrier(
            ID, WORD_COUNTER_AMOUNT, WORD_CLEANER_AMOUNT, self.input_queue
        )
        self._emitted = {}
>>>>>>> bdac778c50589080c48fab314bd1f2731a8f54d5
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

<<<<<<< HEAD
    def _forward_eof(self, eof_in):
        """Reenvía el EOF a todas las particiones sin esperar a las otras
        réplicas: cada partición cierra cuando juntó `emitted` batches."""
        eof = partial_results.EofResult(
            eof_in.client, emitter_id=partial_results.SHARED_EMITTER_ID, emitted=eof_in.emitted
        ).to_tlv()
        for data_output_exchange in self.data_output_exchange:
=======
    def _process_eof(self, client_id):
        batches = self._emitted.pop(client_id, {})
        for target, data_output_exchange in enumerate(self.data_output_exchange):
            eof = partial_results.EofResult(
                client_id, emitter_id=ID, emitted=len(batches.get(target, set()))
            ).to_tlv()
>>>>>>> bdac778c50589080c48fab314bd1f2731a8f54d5
            data_output_exchange.send(eof)

    def process_data_message(self, body, ack, nack):
        try:
            result = partial_results.from_bytes(body)
        except ValueError as e:
            logging.error(f"Error parsing message: {e}")
            ack()
            return

        if isinstance(result, partial_results.ClientAborted):
            self._forward_abort(result.client)
        elif isinstance(result, partial_results.EofResult):
            logging.info(f"[WORD_COUNTER] EOF del cliente {result.client}")
            self._forward_eof(result)
        elif isinstance(result, partial_results.BatchResult):
            logging.debug("Received cleaned words")
            items_by_target = {}
            for cleaned in result.results:
                if not isinstance(cleaned, partial_results.CleanedWords):
                    continue
                for word in set(cleaned.words):
                    wc = partial_results.WordCount(
                        cleaned.client, word, 1, {cleaned.in_language: 1}
                    )
                    target = crc32(word.encode("utf-8")) % len(
                        self.data_output_exchange
                    )
                    items_by_target.setdefault(target, []).append(wc)
<<<<<<< HEAD
            # Un batch a CADA partición, aunque no le toque ninguna palabra: cada
            # una cuenta uno por cada batch del Gateway para saber que no le falta nada.
            for target, data_output_exchange in enumerate(self.data_output_exchange):
                data_output_exchange.send(partial_results.BatchResult(
                    result.client, items_by_target.get(target, []), f"{result.batch_id}.{target}",
                    emitter_id=partial_results.SHARED_EMITTER_ID,
                ).to_tlv())
=======
            for target, items in items_by_target.items():
                batch_id = f"{result.batch_id}.{target}"
                self.data_output_exchange[target].send(
                    partial_results.BatchResult(
                        result.client, items, batch_id, emitter_id=ID
                    ).to_tlv()
                )
                self._emitted.setdefault(result.client, {}).setdefault(
                    target, set()
                ).add(batch_id)
>>>>>>> bdac778c50589080c48fab314bd1f2731a8f54d5
        else:
            logging.error(f"Unknown message type: {type(result)}")
            ack()
            return

        ack()

    def _forward_abort(self, client_id):
        abort = partial_results.ClientAborted(client_id).to_tlv()
        for data_output_exchange in self.data_output_exchange:
            data_output_exchange.send(abort)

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
    logging.info(
        "[WORD_COUNTER] Iniciado correctamente. Esperando conexiones/mensajes..."
    )

    word_counter = WordCounter()
    signal.signal(signal.SIGTERM, word_counter.handle_sigterm)
    signal.signal(signal.SIGINT, word_counter.handle_sigterm)
    heartbeat.start()
    try:
        word_counter.start()
    finally:
        heartbeat.stop()

    logging.info("[WORD_COUNTER] Proceso finalizado.")
    sys.exit(0)


if __name__ == "__main__":
    main()

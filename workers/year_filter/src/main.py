import logging
import os
import signal
import sys
import time

from common import middleware
from common.protocol import internal_protocol

MOM_HOST =  os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]

class YearFilter:
    def __init__(self):
        self.input_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, INPUT_QUEUE
        )
        self.bio_filter_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, "year_filter_output_exchange", ["bio_filter"]
        )
        self.word_cleaner_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, "year_filter_output_exchange", ["word_cleaner"]
        )
        self.output_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, "year_filter_output_queue"
        )

    def process_data_message(self, message, ack, nack):
        # TODO: implementar la serializacion correcta
        fields = internal_protocol.deserialize(message)
        try:
            year = int(message)
            msg = internal_protocol.serialize(fields)
            if year <= 2020:
                self.output_queue.send(msg)
                self.bio_filter_exchange.send(msg)
            self.word_cleaner_exchange.send(msg)
            ack()
        except ValueError:
            logging.error(f"[YEAR_FILTER] Error al procesar el mensaje: {message}. No es un año válido.")
            nack()

    def start(self):
        # TODO: diferenciar eof
        self.input_queue.start_consuming(self.process_data_message)

    def stop(self):
        self.input_queue.stop_consuming()
        self.input_queue.close()
        self.bio_filter_exchange.close()
        self.word_cleaner_exchange.close()
        self.output_queue.close()


def handle_sigterm(signum, frame):
    """Captura SIGTERM/SIGINT para un Graceful Quit."""

    logging.info("[YEAR_FILTER] Señal {signum} recibida. Deteniendo servicios...")
    raise KeyboardInterrupt

def main():
    logging.basicConfig(level=logging.INFO)
    logging.info("[YEAR_FILTER] Iniciado correctamente. Esperando conexiones/mensajes...")

    signal.signal(signal.SIGTERM, handle_sigterm)
    signal.signal(signal.SIGINT, handle_sigterm)

    try:
        year_filter = YearFilter()
        year_filter.start()
    except KeyboardInterrupt:
        logging.info("[YEAR_FILTER] Interrupción de teclado recibida. Deteniendo servicios...")
        year_filter.stop()

    logging.info("[YEAR_FILTER] Proceso finalizado.")
    sys.exit(0)
    return 0


if __name__ == "__main__":
    main()

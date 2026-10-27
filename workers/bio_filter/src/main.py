import logging
import os
import signal
import sys
import time

from common.middleware import middleware
from common.protocol import internal_protocol

MOM_HOST =  os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]

class BioFilter:
    def __init__(self):
        self.input_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, INPUT_QUEUE
        )
        self.output_queue = middleware.MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, "bio_filter_output_queue"
        )

    def process_data_message(self, message, ack, nack):
        # TODO: implementar la serializacion correcta
        fields = internal_protocol.deserialize(message)
        try:
            if "bio" in fields.get("sections", []):
                msg = internal_protocol.serialize(fields)
                self.output_queue.send(msg)
                ack()
        except ValueError:
            logging.error(f"[BIO_FILTER] Error al procesar el mensaje: {message}.")
            nack()

    def start(self):
        # TODO: diferenciar eof
        self.input_queue.start_consuming(self.process_data_message)

    def stop(self):
        self.input_queue.stop_consuming()
        self.input_queue.close()
        self.output_queue.close()


def handle_sigterm(signum, frame):
    """Captura SIGTERM/SIGINT para un Graceful Quit."""

    logging.info("[BIO_FILTER] Señal {signum} recibida. Deteniendo servicios...")
    raise KeyboardInterrupt

def main():
    logging.basicConfig(level=logging.INFO)
    logging.info("[BIO_FILTER] Iniciado correctamente. Esperando conexiones/mensajes...")

    signal.signal(signal.SIGTERM, handle_sigterm)
    signal.signal(signal.SIGINT, handle_sigterm)

    try:
        bio_filter = BioFilter()
        bio_filter.start()
    except KeyboardInterrupt:
        logging.info("[BIO_FILTER] Deteniendo servicios...")
        bio_filter.stop()
        
    logging.info("[BIO_FILTER] Proceso finalizado.")
    sys.exit(0)
    return 0


if __name__ == "__main__":
    main()

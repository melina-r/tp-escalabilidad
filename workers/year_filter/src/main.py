import logging
import os
import signal

from common.middleware.middleware_rabbitmq import MessageMiddlewareQueueRabbitMQ
from common.protocol.partial_results import Article, Before2020En

MOM_HOST = os.environ.get("MOM_HOST", "localhost")
INPUT_QUEUE = os.environ.get("INPUT_QUEUE", "year_filter_input")
OUTPUT_QUEUE = os.environ.get("OUTPUT_QUEUE", "year_filter_output")
NEXT_STEP_QUEUE = os.environ.get("NEXT_STEP_QUEUE", "next_step_queue")

running = True


def handle_sigterm(signum, frame):
    """Captura SIGTERM/SIGINT para un Graceful Quit."""
    global running

    logging.info("[YEAR_FILTER] Señal {signum} recibida. Deteniendo servicios...")
    running = False


class YearFilter:
    def __init__(self):
        self.input_queue = MessageMiddlewareQueueRabbitMQ(MOM_HOST, INPUT_QUEUE)
        self.output_queue = MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_QUEUE)
        self.next_step_queue = MessageMiddlewareQueueRabbitMQ(MOM_HOST, NEXT_STEP_QUEUE)
        self.shutdown = False

    def process_data_message(self, message, ack, nack):
        # en input queue solo deberian recibirse Articles o EOF
        # TODO: validar si es EOF y hacer lo que corresponda
        try:
            article = Article.from_bytes(message)
        except ValueError as error:
            logging.error(f"Error al deserializar el mensaje: {error}")
            nack()
            return
        
        # TODO: manejar error en el parseo de la fecha
        year = int(article.date_modified.split("-")[0])
        if year <= 2020 and article.in_language == "en":
            self.output_queue.send(
                Before2020En(
                    article.client, article.url, article.date_modified
                ).to_tlv()
            )

        self.next_step_queue.send(article.to_tlv())
        ack()

    def start(self):
        self.input_queue.start_consuming(self.process_data_message)

    def stop(self):
        if self.shutdown:
            return
        self.shutdown = True
        self.input_queue.stop_consuming()
        self.output_queue.close()
        self.next_step_queue.close()

    def handle_sigterm(self, signum, frame):
        logging.info("Received SIGTERM signal")
        self.input_queue.stop_consuming()


def main():
    logging.basicConfig(level=logging.INFO)
    year_filter = YearFilter()
    signal.signal(signal.SIGTERM, year_filter.handle_sigterm)
    try:
        year_filter.start()
    except KeyboardInterrupt:
        logging.info("Year filter stopped by user")
    except Exception as e:
        logging.error(f"Error starting year filter: {e}")
    finally:
        year_filter.stop()
    return 0


if __name__ == "__main__":
    main()

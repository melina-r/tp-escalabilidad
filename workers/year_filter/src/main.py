import logging
import os
import signal

from common.middleware.middleware_rabbitmq import MessageMiddlewareQueueRabbitMQ
from common.protocol.partial_results import Article, Before2020En, EofResult, from_bytes

MOM_HOST = os.environ.get("MOM_HOST", "localhost")
INPUT_QUEUE = os.environ.get("INPUT_QUEUE", "year_filter_input")
OUTPUT_QUEUE = os.environ.get("OUTPUT_QUEUE", "year_filter_output")
NEXT_STEP_QUEUE = os.environ.get("NEXT_STEP_QUEUE", "next_step_queue")

class YearFilter:
    def __init__(self, input_queue=None, output_queue=None, next_step_queue=None):
        self.input_queue = input_queue or MessageMiddlewareQueueRabbitMQ(MOM_HOST, INPUT_QUEUE)
        self.output_queue = output_queue or MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_QUEUE)
        self.next_step_queue = next_step_queue or MessageMiddlewareQueueRabbitMQ(MOM_HOST, NEXT_STEP_QUEUE)
        self.shutdown = False

    def process_data_message(self, message, ack, nack):
        try:
            input_result = from_bytes(message)
        except ValueError as error:
            logging.error(f"Error al deserializar el mensaje: {error}")
            nack()
            return

        if isinstance(input_result, EofResult):
            self.output_queue.send(input_result.to_tlv())
            self.next_step_queue.send(input_result.to_tlv())
            ack()
            return

        if not isinstance(input_result, Article):
            logging.error(
                "Unexpected result type in year filter: %s",
                type(input_result).__name__,
            )
            nack()
            return

        article = input_result
        try:
            year = int(article.date_modified.split("-", 1)[0])
        except (AttributeError, ValueError):
            logging.error("Invalid date_modified in article: %r", article.date_modified)
            # Skip this article and continue processing, no requeue
            ack()
            return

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
        try:
            self.input_queue.stop_consuming()
        finally:
            self.input_queue.close()
            self.output_queue.close()
            self.next_step_queue.close()

    def handle_sigterm(self, signum, frame):
        logging.info("Received SIGTERM signal")
        self.stop()


def main():
    logging.basicConfig(level=logging.INFO)
    year_filter = YearFilter()
    signal.signal(signal.SIGTERM, year_filter.handle_sigterm)
    signal.signal(signal.SIGINT, year_filter.handle_sigterm)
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

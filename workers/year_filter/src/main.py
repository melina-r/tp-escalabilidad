import logging
import os
import signal
import threading

from common import middleware
from common.middleware.middleware_rabbitmq import MessageMiddlewareExchangeRabbitMQ, MessageMiddlewareQueueRabbitMQ
from common.protocol.partial_results import (
    Article,
    BatchResult,
    Before2020En,
    EofResult,
    from_bytes,
)

MOM_HOST = os.environ.get("MOM_HOST", "localhost")
INPUT_QUEUE = os.environ.get("INPUT_QUEUE", "year_filter_input")
OUTPUT_QUEUE = os.environ.get("OUTPUT_QUEUE", "year_filter_output")
NEXT_STEP_QUEUE = os.environ.get("NEXT_STEP_QUEUE", "next_step_queue")
CONTROL_EXCHANGE = os.environ.get("CONTROL_EXCHANGE", "control_exchange")
YEAR_FILTER_AMOUNT = int(os.environ.get("YEAR_FILTER_AMOUNT", "1"))
BATCH_SIZE = int(os.environ.get("YEAR_FILTER_BATCH_SIZE", "100"))
ID = int(os.environ.get("YEAR_FILTER_ID", os.environ.get("ID", "0")))

class YearFilter:
    def __init__(self, input_queue=None, output_queue=None, next_step_queue=None, control_exchange=None):
        if BATCH_SIZE < 1:
            raise ValueError("YEAR_FILTER_BATCH_SIZE must be greater than zero")
        self.input_queue = input_queue or MessageMiddlewareQueueRabbitMQ(MOM_HOST, INPUT_QUEUE)
        self.output_queue = output_queue or MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_QUEUE)
        self.next_step_queue = next_step_queue or MessageMiddlewareQueueRabbitMQ(MOM_HOST, NEXT_STEP_QUEUE)
        self.control_output_exchange = MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST,
            CONTROL_EXCHANGE,
            [f"{CONTROL_EXCHANGE}_{(ID + 1) % YEAR_FILTER_AMOUNT}"],
        ) if control_exchange is None else control_exchange
        self.control_input_exchange = MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST,
            CONTROL_EXCHANGE,
            [f"{CONTROL_EXCHANGE}_{ID}"],
        )
        self.threads = []
        self.shutdown = False
        self.output_batches = {}

    def _send_output_data(self, result):
        batch = self.output_batches.setdefault(result.client, [])
        batch.append(result)
        if len(batch) >= BATCH_SIZE:
            self._flush_output_batch(result.client)

    def _flush_output_batch(self, client_id):
        batch = self.output_batches.get(client_id, [])
        if batch:
            self.output_queue.send(BatchResult(client_id, batch).to_tlv())
            self.output_batches[client_id] = []

    def _send_output_eof(self, result):
        self._flush_output_batch(result.client)
        self.output_queue.send(result.to_tlv())
        self.output_batches.pop(result.client, None)

    def process_data_message(self, message, ack, nack):
        try:
            input_result = from_bytes(message)
        except ValueError as error:
            logging.error(f"Error al deserializar el mensaje: {error}")
            nack()
            return

        if isinstance(input_result, EofResult):
            self._send_output_eof(input_result)
            self.control_output_exchange.send(
                message,
            )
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
            self._send_output_data(
                Before2020En(
                    article.client, article.url, article.date_modified
                )
            )

        self.next_step_queue.send(article.to_tlv())
        ack()

    def _recv_eof(self, message, ack, nack):
        try:
            input_result = from_bytes(message)
        except ValueError as error:
            logging.error(f"Error al deserializar el mensaje: {error}")
            nack()
            return

        if isinstance(input_result, EofResult):
            self._send_output_eof(input_result)
            ack()
        else:
            logging.error(
                "Unexpected result type in EOF handler: %s",
                type(input_result).__name__,
            )
            nack()

    def process_control_messsage(self, message, ack, nack):
        logging.info("Process control message")
        try:
            result = from_bytes(message)
        except Exception as e:
            logging.error(f"Error deserializing control message: {e}")
            nack()
            return

        if isinstance(result, EofResult):
            self._send_output_eof(result)

        ack()

    def start(self):
        thread = threading.Thread(
            target=self.control_input_exchange.start_consuming,
            args=(self.process_control_messsage,),
        )
        thread.start()
        self.threads.append(thread)
        self.input_queue.start_consuming(self.process_data_message)

    def stop(self):
        if self.shutdown:
            return
        self.shutdown = True


        try:
            self.input_queue.stop_consuming()
            self.control_input_exchange.stop_consuming()
            for t in self.threads:
                t.join()
        finally:
            self.input_queue.close()
            self.output_queue.close()
            self.control_input_exchange.close()
            self.control_output_exchange.close()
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

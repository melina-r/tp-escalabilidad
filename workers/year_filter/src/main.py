import logging
import os
import signal

from common.middleware.middleware_rabbitmq import MessageMiddlewareQueueRabbitMQ
from common.protocol.partial_results import (
    Article,
    BatchResult,
    Before2020En,
    ClientAborted,
    EofResult,
    from_bytes,
)
from common.utils import heartbeat
from common.utils.eof_token import EofTokenBarrier
from common.utils.logger import setup_logging

MOM_HOST = os.environ.get("MOM_HOST", "localhost")
INPUT_QUEUE = os.environ.get("INPUT_QUEUE", "year_filter_input")
OUTPUT_QUEUE = os.environ.get("OUTPUT_QUEUE", "year_filter_output")
NEXT_STEP_QUEUE = os.environ.get("NEXT_STEP_QUEUE", "next_step_queue")
YEAR_FILTER_AMOUNT = int(os.environ.get("YEAR_FILTER_AMOUNT", "1"))
UPSTREAM_AMOUNT = int(os.environ.get("UPSTREAM_AMOUNT", "1"))
BATCH_SIZE = int(os.environ.get("YEAR_FILTER_BATCH_SIZE", "100"))
ID = int(os.environ.get("YEAR_FILTER_ID", os.environ.get("ID", "0")))


class YearFilter:
    def __init__(self, input_queue=None, output_queue=None, next_step_queue=None):
        if BATCH_SIZE < 1:
            raise ValueError("YEAR_FILTER_BATCH_SIZE must be greater than zero")
        self.input_queue = input_queue or MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, INPUT_QUEUE
        )
        self.output_queue = output_queue or MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, OUTPUT_QUEUE
        )
        self.next_step_queue = next_step_queue or MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, NEXT_STEP_QUEUE
        )
        self.eof_barrier = EofTokenBarrier(
            ID, YEAR_FILTER_AMOUNT, UPSTREAM_AMOUNT, self.input_queue
        )
        self._emitted = {}

    def _finish_client(self, client_id):
        """Esta réplica ya procesó todos los artículos del cliente: cerrar."""
        counts = self._emitted.pop(client_id, {})
        self.output_queue.send(
            EofResult(
                client_id,
                emitter_id=ID,
                emitted=len(counts.get("out", ())),
                stage="year_filter",
            ).to_tlv()
        )
        self.next_step_queue.send(
            EofResult(
                client_id,
                emitter_id=ID,
                emitted=len(counts.get("next", ())),
                stage="year_filter",
            ).to_tlv()
        )

    def process_data_message(self, message, ack, nack):
        try:
            input_result = from_bytes(message)
        except ValueError as error:
            logging.error(f"Error al deserializar el mensaje: {error}")
            ack()
            return

        if isinstance(input_result, ClientAborted):
            self._emitted.pop(input_result.client, None)
            self.eof_barrier.on_abort(input_result, self._forward_abort)
            ack()
            return

        if self.eof_barrier.is_aborted(input_result.client):
            ack()
            return

        if isinstance(input_result, EofResult):
            self.eof_barrier.on_token(input_result, self._finish_client)
            ack()
            return

        if isinstance(input_result, BatchResult):
            articles = input_result.results
        else:
            logging.error(
                "Unexpected result type in year filter: %s",
                type(input_result).__name__,
            )
            ack()
            return

        before2020, forwarded = [], []
        for article in articles:
            if not isinstance(article, Article):
                continue
            try:
                year = int(article.date_modified.split("-", 1)[0])
            except (AttributeError, ValueError):
                logging.error(
                    "Invalid date_modified in article: %r", article.date_modified
                )
                # evitamos reencolar para no entrar en un loop infinito
                continue

            if year <= 2020 and article.in_language == "en":
                before2020.append(
                    Before2020En(article.client, article.url, article.date_modified)
                )
            forwarded.append(article)
        if before2020:
            batch_id = f"{input_result.batch_id}.0"
            self.output_queue.send(
                BatchResult(
                    input_result.client,
                    before2020,
                    batch_id,
                    emitter_id=ID,
                    stage="year_filter",
                ).to_tlv()
            )
            self._emitted.setdefault(input_result.client, {}).setdefault(
                "out", set()
            ).add(batch_id)
        if forwarded:
            batch_id = f"{input_result.batch_id}.1"
            self.next_step_queue.send(
                BatchResult(
                    input_result.client,
                    forwarded,
                    batch_id,
                    emitter_id=ID,
                    stage="year_filter",
                ).to_tlv()
            )
            self._emitted.setdefault(input_result.client, {}).setdefault(
                "next", set()
            ).add(batch_id)
        ack()

    def _forward_abort(self, client_id):
        self.next_step_queue.send(ClientAborted(client_id).to_tlv())

    def handle_sigterm(self, signum, frame):
        logging.info("Received signal %s, stopping year filter", signum)
        self.input_queue.add_callback_threadsafe(self.input_queue.stop_consuming)

    def start(self):
        try:
            self.input_queue.start_consuming(self.process_data_message)
        finally:
            for queue in (self.input_queue, self.output_queue, self.next_step_queue):
                try:
                    queue.close()
                except Exception:
                    logging.exception("Error closing year filter queue")


def main():
    setup_logging()
    year_filter = YearFilter()
    signal.signal(signal.SIGTERM, year_filter.handle_sigterm)
    signal.signal(signal.SIGINT, year_filter.handle_sigterm)
    heartbeat.start()
    try:
        year_filter.start()
    except Exception:
        logging.exception("Year filter failed")
    finally:
        heartbeat.stop()
    logging.info("Year filter finished")
    return 0


if __name__ == "__main__":
    main()

import logging
import os
import signal

from common.middleware.middleware_rabbitmq import MessageMiddlewareQueueRabbitMQ
from common.protocol.partial_results import (
    SHARED_EMITTER_ID,
    Article,
    BatchResult,
    Before2020En,
    ClientAborted,
    EofResult,
    from_bytes,
)
from common.utils import heartbeat
from common.utils.logger import setup_logging

MOM_HOST = os.environ.get("MOM_HOST", "localhost")
INPUT_QUEUE = os.environ.get("INPUT_QUEUE", "year_filter_input")
OUTPUT_QUEUE = os.environ.get("OUTPUT_QUEUE", "year_filter_output")
NEXT_STEP_QUEUE = os.environ.get("NEXT_STEP_QUEUE", "next_step_queue")
BATCH_SIZE = int(os.environ.get("YEAR_FILTER_BATCH_SIZE", "100"))
STAGE = "year_filter"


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

    def _forward_eof(self, eof):
        """Reenvía el EOF sin esperar a las otras réplicas: el receptor cierra
        cuando juntó `eof.emitted` batches, lleguen antes o después del EOF."""
        for queue in (self.output_queue, self.next_step_queue):
            queue.send(
                EofResult(
                    eof.client,
                    emitter_id=SHARED_EMITTER_ID,
                    emitted=eof.emitted,
                    stage=STAGE,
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
            self._forward_abort(input_result.client)
            ack()
            return

        if isinstance(input_result, EofResult):
            self._forward_eof(input_result)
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

        # Un batch por salida aunque esté vacío: el receptor cuenta uno por cada
        # batch del Gateway para saber que no le falta nada.
        client = input_result.client
        self.output_queue.send(
            BatchResult(
                client,
                before2020,
                f"{input_result.batch_id}.0",
                emitter_id=SHARED_EMITTER_ID,
                stage=STAGE,
            ).to_tlv()
        )
        self.next_step_queue.send(
            BatchResult(
                client,
                forwarded,
                f"{input_result.batch_id}.1",
                emitter_id=SHARED_EMITTER_ID,
                stage=STAGE,
            ).to_tlv()
        )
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

import json
import logging
import os
import signal
import socket
import threading
import time

from common import middleware
from common.middleware.middleware_rabbitmq import MessageMiddlewareQueueRabbitMQ
from common.protocol.partial_results import Article, Before2020En, EofResult, from_bytes

MOM_HOST = os.getenv("MOM_HOST", "localhost")
INPUT_QUEUE = os.getenv("INPUT_QUEUE", "year_filter_input")
OUTPUT_QUEUE = os.getenv("OUTPUT_QUEUE", "year_filter_output")
NEXT_STEP_QUEUE = os.getenv("NEXT_STEP_QUEUE", "next_step_queue")
CONTROL_EXCHANGE = os.getenv("YEAR_FILTER_CONTROL_EXCHANGE", "year_filter_control")
REPLICA_COUNT = int(os.getenv("REPLICA_COUNT", "1"))
STARTUP_TIMEOUT = float(os.getenv("YEAR_FILTER_STARTUP_TIMEOUT", "60"))


class YearFilter:
    def __init__(
        self,
        input_queue=None,
        output_queue=None,
        next_step_queue=None,
        eof_exchange=None,
        eof_publisher=None,
        replica_count=None,
        instance_id=None,
    ):
        self.replica_count = REPLICA_COUNT if replica_count is None else replica_count
        if self.replica_count < 1:
            raise ValueError("replica_count must be greater than zero")
        self.instance_id = instance_id or socket.gethostname()

        # Data queues
        self.input_queue = input_queue or MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, INPUT_QUEUE
        )
        self.output_queue = output_queue or MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, OUTPUT_QUEUE, publisher_confirms=True
        )
        self.next_step_queue = next_step_queue or MessageMiddlewareQueueRabbitMQ(
            MOM_HOST, NEXT_STEP_QUEUE, publisher_confirms=True
        )

        # Control exchange for EOF coordination among replicas
        self.eof_exchange = eof_exchange or middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, CONTROL_EXCHANGE, ["eof", "done", "ready"]
        )
        self.eof_publisher = eof_publisher or middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, CONTROL_EXCHANGE, ["eof", "done", "ready"],
            publisher_confirms=True,
        )

        self.eof_by_client = {}
        self.finished_clients = set()
        self.ready_replicas = set()
        self.ready_lock = threading.Lock()
        self.replicas_ready = threading.Event()
        self.shutdown = False

    @staticmethod
    def _control_message(event, client_id=None, **fields):
        message = {"event": event, **fields}
        if client_id is not None:
            message["client"] = client_id
        return json.dumps(message, separators=(",", ":")).encode("utf-8")

    def eof_receiver(self, body, ack, nack):
        try:
            message = json.loads(body)
            event = message["event"]
            if event == "ready":
                if not isinstance(message["replica"], str):
                    raise ValueError("Invalid replica id in readiness message")
            elif (
                event not in ("eof", "done")
                or not isinstance(message["client"], str)
                or not isinstance(message["coordinator"], str)
                or (event == "done" and not isinstance(message["replica"], str))
            ):
                raise ValueError("Invalid YearFilter control message")
        except (
            UnicodeDecodeError,
            json.JSONDecodeError,
            KeyError,
            TypeError,
            ValueError,
        ) as error:
            logging.error("Error parsing YearFilter control message: %s", error)
            nack()
            return

        if event == "ready":
            with self.ready_lock:
                self.ready_replicas.add(message["replica"])
                if len(self.ready_replicas) >= self.replica_count:
                    self.replicas_ready.set()
            ack()
            return

        def handle_control_message():
            try:
                self._process_control_message(message)
            except Exception:
                logging.exception("Error processing YearFilter control message")
                self.eof_exchange.connection.add_callback_threadsafe(nack)
                return
            self.eof_exchange.connection.add_callback_threadsafe(ack)

        self.input_queue.connection.add_callback_threadsafe(handle_control_message)

    def _process_control_message(self, message):
        client_id = message["client"]
        coordinator = message["coordinator"]
        if client_id in self.finished_clients:
            return

        state = self.eof_by_client.setdefault(
            client_id, {"coordinator": coordinator, "replicas": set(), "done_sent": False}
        )
        if state["coordinator"] != coordinator:
            logging.error("Conflicting EOF coordinator for client %s", client_id)
            return

        if message["event"] == "eof":
            if state["done_sent"]:
                return
            self.eof_publisher.send(
                self._control_message(
                    "done",
                    client_id,
                    coordinator=coordinator,
                    replica=self.instance_id,
                ),
                routing_key="done",
            )
            state["done_sent"] = True
            return

        state["replicas"].add(message["replica"])
        if len(state["replicas"]) < self.replica_count:
            return

        if coordinator == self.instance_id:
            eof_message = EofResult(client_id).to_tlv()
            self.output_queue.send(eof_message)
            self.next_step_queue.send(eof_message)
        self.finished_clients.add(client_id)
        del self.eof_by_client[client_id]

    def process_data_message(self, message, ack, nack):
        try:
            input_result = from_bytes(message)
        except ValueError as error:
            logging.error(f"Error al deserializar el mensaje: {error}")
            nack()
            return

        if isinstance(input_result, EofResult):
            # Keep the single-instance/test construction path compatible when
            # no replica coordination state was configured.
            if not hasattr(self, "eof_publisher"):
                eof_message = input_result.to_tlv()
                self.output_queue.send(eof_message)
                self.next_step_queue.send(eof_message)
                ack()
                return
            self.eof_publisher.send(
                self._control_message(
                    "eof", input_result.client, coordinator=self.instance_id
                ),
                routing_key="eof",
            )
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
            nack()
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
        t = threading.Thread(
            target=self.eof_exchange.start_consuming, args=(self.eof_receiver,)
        )
        t.start()
        try:
            ready_message = self._control_message(
                "ready", replica=self.instance_id
            )
            deadline = time.monotonic() + STARTUP_TIMEOUT
            while not self.replicas_ready.is_set():
                self.eof_publisher.send(ready_message, routing_key="ready")
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    with self.ready_lock:
                        ready_count = len(self.ready_replicas)
                    raise TimeoutError(
                        f"YearFilter received readiness from "
                        f"{ready_count}/{self.replica_count} replicas"
                    )
                self.replicas_ready.wait(min(1, remaining))
            self.input_queue.start_consuming(self.process_data_message)
        finally:
            self.eof_exchange.stop_consuming()
            t.join()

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
            self.eof_exchange.close()
            self.eof_publisher.close()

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

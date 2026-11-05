import json
import logging
import os
import signal
import socket
import sys
import threading
import time
from zlib import crc32

from common import middleware
from common.middleware.middleware_rabbitmq import MessageMiddlewareQueueRabbitMQ
from common.protocol import partial_results
from common.middleware.middleware_rabbitmq import MessageMiddlewareQueueRabbitMQ

MOM_HOST = os.getenv("MOM_HOST", "localhost")
WORD_COUNTER_CONTROL_EXCHANGE = os.getenv("WORD_COUNTER_CONTROL_EXCHANGE", "control_ex")
INPUT_QUEUE = os.getenv("INPUT_QUEUE", "words_queue")
AGGREGATION_AMOUNT = int(os.getenv("AGGREGATION_AMOUNT", "2"))
AGGREGATION_PREFIX = os.getenv("AGGREGATION_PREFIX", "count_aggregation")
REPLICA_COUNT = int(os.getenv("WORD_COUNTER_REPLICAS", "1"))
STARTUP_TIMEOUT = float(os.getenv("WORD_COUNTER_STARTUP_TIMEOUT", "60"))


class WordCounter:
    def __init__(
        self,
        output_queue=None,
        eof_exchange=None,
        eof_publisher=None,
        input_queue=None,
        replica_count=None,
        instance_id=None,
    ):
        self.replica_count = REPLICA_COUNT if replica_count is None else replica_count
        if self.replica_count < 1:
            raise ValueError("replica_count must be greater than zero")
        self.instance_id = instance_id or socket.gethostname()
        self.lock = threading.Lock()

        self.eof_exchange = eof_exchange or middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, WORD_COUNTER_CONTROL_EXCHANGE, ["eof", "ready"]
        )
        self.eof_publisher = eof_publisher or middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST,
            WORD_COUNTER_CONTROL_EXCHANGE,
            ["eof", "ready"],
            publisher_confirms=True,
        )

        self.input_queue = input_queue or MessageMiddlewareQueueRabbitMQ(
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
                        publisher_confirms=True,
                    )
                )

        self.amount_by_word = {}
        self.flushed_clients = set()
        self.ready_replicas = set()
        self.replicas_ready = threading.Event()
        self.shutdown = False


    def _process_data(self, cleaned):
        if cleaned.client in self.flushed_clients:
            return
        for word in set(cleaned.words):
            key = (cleaned.client, word)
            self.amount_by_word[key] = self.amount_by_word.get(
                key, partial_results.WordCount(cleaned.client, word, 0)
            ) + partial_results.WordCount(cleaned.client, word, 1, {cleaned.in_language: 1})

    @staticmethod
    def _control_message(event, **fields):
        return json.dumps(
            {"event": event, **fields}, separators=(",", ":")
        ).encode("utf-8")

    def _process_eof(self, client_id):
        with self.lock:
            if client_id in self.flushed_clients:
                return False

            logging.info("[WORD_COUNTER] Flushing client %s", client_id)
            for (record_client, word), word_count in list(self.amount_by_word.items()):
                if record_client != client_id:
                    continue
                target = crc32(word.encode("utf-8")) % len(self.data_output_exchange)
                self.data_output_exchange[target].send(word_count.to_tlv())
                del self.amount_by_word[(record_client, word)]

            eof_message = partial_results.EofResult(client_id).to_tlv()
            for data_output_exchange in self.data_output_exchange:
                data_output_exchange.send(eof_message)
            self.flushed_clients.add(client_id)
            return True

    def _process_control_message(self, message):
        if message["event"] == "ready":
            self.ready_replicas.add(message["replica"])
            if len(self.ready_replicas) >= self.replica_count:
                self.replicas_ready.set()
            return

        if message["origin"] != self.instance_id:
            self._process_eof(message["client"])

    def process_data_message(self, body, ack, nack):
        try:
            result = partial_results.from_bytes(body)
        except ValueError as e:
            logging.error(f"Error parsing message: {e}")
            nack()
            return

        if isinstance(result, partial_results.EofResult):
            if self._process_eof(result.client):
                self.eof_publisher.send(
                    self._control_message(
                        "eof", client=result.client, origin=self.instance_id
                    ),
                    routing_key="eof",
                )

        elif isinstance(result, partial_results.CleanedWords):
            logging.info("Received cleaned words")
            self._process_data(result)

        else:
            logging.error(f"Unknown message type: {type(result)}")
            nack()
            return

        ack()

    def eof_receiver(self, body, ack, nack):
        try:
            message = json.loads(body)
            if message.get("event") == "ready":
                if not isinstance(message.get("replica"), str):
                    raise ValueError("Invalid WordCounter readiness message")
            elif (
                message.get("event") != "eof"
                or not isinstance(message.get("client"), str)
                or not isinstance(message.get("origin"), str)
            ):
                raise ValueError("Invalid WordCounter control message")
        except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError) as error:
            logging.error("Error parsing WordCounter control message: %s", error)
            nack()
            return

        if message["event"] == "ready":
            self._process_control_message(message)
            ack()
            return

        if message["origin"] == self.instance_id:
            ack()
            return

        def process_eof():
            try:
                self._process_control_message(message)
            except Exception:
                logging.exception("Error processing WordCounter EOF")
                self.eof_exchange.connection.add_callback_threadsafe(nack)
                return
            self.eof_exchange.connection.add_callback_threadsafe(ack)

        self.input_queue.connection.add_callback_threadsafe(process_eof)


    def handle_sigterm(self, signum, frame):
        """Captura SIGTERM/SIGINT para un Graceful Quit."""
        logging.info(f"[WORD_COUNTER] Señal {signum} recibida. Deteniendo servicios...")
        self.shutdown = True
        self.input_queue.connection.add_callback_threadsafe(self.input_queue.stop_consuming)
        self.eof_exchange.connection.add_callback_threadsafe(self.eof_exchange.stop_consuming)

    def start(self):
        t = threading.Thread(
            target=self.eof_exchange.start_consuming,
            args=(self.eof_receiver,),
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
                    raise TimeoutError(
                        f"WordCounter received readiness from "
                        f"{len(self.ready_replicas)}/{self.replica_count} replicas"
                    )
                self.replicas_ready.wait(min(1, remaining))
            self.input_queue.start_consuming(self.process_data_message)
        finally:
            self.eof_exchange.stop_consuming()
            t.join()
            self.input_queue.close()
            self.eof_exchange.close()
            self.eof_publisher.close()
            for e in self.data_output_exchange:
                e.close()

def main():
    logging.basicConfig(level=logging.INFO)
    logging.info("[WORD_COUNTER] Iniciado correctamente. Esperando conexiones/mensajes...")

    word_counter = WordCounter()
    signal.signal(signal.SIGTERM, word_counter.handle_sigterm)
    signal.signal(signal.SIGINT, word_counter.handle_sigterm)

    word_counter.start()

    logging.info("[WORD_COUNTER] Proceso finalizado.")
    sys.exit(0)



if __name__ == "__main__":
    main()

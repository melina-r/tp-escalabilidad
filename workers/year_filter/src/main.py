import logging
import os
import signal
import threading

from common.middleware.middleware import MessageMiddlewareDisconnectedError
from common.middleware.middleware_rabbitmq import (
    MessageMiddlewareExchangeRabbitMQ,
    MessageMiddlewareQueueRabbitMQ,
)
from common.protocol.partial_results import (
    Article,
    BatchResult,
    Before2020En,
    EofResult,
    from_bytes,
)
from common.utils.logger import setup_logging

MOM_HOST = os.environ.get("MOM_HOST", "localhost")
INPUT_QUEUE = os.environ.get("INPUT_QUEUE", "year_filter_input")
OUTPUT_QUEUE = os.environ.get("OUTPUT_QUEUE", "year_filter_output")
NEXT_STEP_QUEUE = os.environ.get("NEXT_STEP_QUEUE", "next_step_queue")
CONTROL_EXCHANGE = os.environ.get("CONTROL_EXCHANGE", "control_exchange")
YEAR_FILTER_AMOUNT = int(os.environ.get("YEAR_FILTER_AMOUNT", "1"))
BATCH_SIZE = int(os.environ.get("YEAR_FILTER_BATCH_SIZE", "100"))
ID = int(os.environ.get("YEAR_FILTER_ID", os.environ.get("ID", "0")))

setup_logging()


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
        self.control_input_exchange = None
        self._shutdown_event = threading.Event()
        self._control_ready = threading.Event()
        self._data_done = threading.Event()
        self._state_lock = threading.Lock()
        self._started = False
        self._stop_requested = False
        self._control_stop_requested = False
        self._main_resources_closed = False
        self._resource_thread_id = threading.get_ident()
        self._data_thread_id = None
        self._control_thread = None
        self._control_error = None
        self._runtime_error = None
        self._cleanup_errors = []
        self.output_batches = {}
        self._eof_seen_clients = set()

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
        self.next_step_queue.send(message)
        try:
            input_result = from_bytes(message)
        except ValueError as error:
            logging.error(f"[YEAR_FILTER] Error al deserializar el mensaje: {error}")
            nack()
            return

        if isinstance(input_result, EofResult):
            logging.info("[YEAR_FILTER] Processing EOF for client %s", input_result.client)
            self._eof_seen_clients.add(input_result.client)
            self._send_output_eof(input_result)
            self.control_output_exchange.send(
                message,
            )
            ack()
            return

        articles = []
        if isinstance(input_result, Article):
            articles = [input_result]
        elif isinstance(input_result, BatchResult):
            logging.info("[YEAR_FILTER] Processing batch result with %d articles", len(input_result.results))
            articles = input_result.results
        else:
            logging.error(
                "[YEAR_FILTER] Unexpected result type in year filter: %s",
                type(input_result).__name__,
            )
            nack()
            return

        for article in articles:
            if not isinstance(article, Article):
                continue
            try:
                year = int(article.date_modified.split("-", 1)[0])
            except (AttributeError, ValueError):
                logging.error("[YEAR_FILTER] Invalid date_modified in article: %r", article.date_modified)
                # Skip this article and continue processing, no requeue
                continue

            if year <= 2020 and article.in_language == "en":
                self._send_output_data(
                    Before2020En(
                        article.client, article.url, article.date_modified
                    )
                )

        ack()

    def _recv_eof(self, message, ack, nack):
        try:
            input_result = from_bytes(message)
        except ValueError as error:
            logging.error(f"[YEAR_FILTER] Error al deserializar el mensaje: {error}")
            nack()
            return

        if isinstance(input_result, EofResult):
            self._send_output_eof(input_result)
            ack()
        else:
            logging.error(
                "[YEAR_FILTER] Unexpected result type in EOF handler: %s",
                type(input_result).__name__,
            )
            nack()

    def process_control_messsage(self, message, ack, nack):
        logging.info("[YEAR_FILTER] Process control message")
        try:
            result = from_bytes(message)
        except Exception:
            logging.exception("[YEAR_FILTER] Error deserializing control message")
            nack()
            return

        if isinstance(result, EofResult):
            if result.client in self._eof_seen_clients:
                logging.info("[YEAR_FILTER] EOF already seen for client %s, skipping", result.client)
                ack()
                return
            self._eof_seen_clients.add(result.client)
            if (
                self._data_thread_id is None
                or threading.get_ident() == self._data_thread_id
            ):
                self._send_output_eof(result)
                self.control_output_exchange.send(message)
                self.next_step_queue.send(result.to_tlv())
                ack()
                return

            def forward_eof():
                try:
                    self._send_output_eof(result)
                    self.control_output_exchange.send(message)
                    self.next_step_queue.send(result.to_tlv())
                except Exception:
                    logging.exception("[YEAR_FILTER] Error forwarding control EOF")
                    self._schedule_control_ack(nack)
                else:
                    self._schedule_control_ack(ack)

            try:
                self.input_queue.add_callback_threadsafe(forward_eof)
            except Exception:
                logging.exception("[YEAR_FILTER] Could not schedule control EOF processing")
                nack()
            return

        ack()

    def _schedule_control_ack(self, callback):
        exchange = self.control_input_exchange
        if exchange is None:
            logging.error("[YEAR_FILTER] Cannot acknowledge control message: consumer is unavailable")
            return
        try:
            exchange.add_callback_threadsafe(callback)
        except Exception:
            logging.exception("[YEAR_FILTER] Could not schedule control-message acknowledgement")

    def _service_publisher_connections(self):
        if self._shutdown_event.is_set():
            return
        for publisher, name in (
            (self.output_queue, "output queue"),
            (self.control_output_exchange, "control output exchange"),
            (self.next_step_queue, "next-step queue"),
        ):
            try:
                publisher.process_data_events()
            except Exception as error:
                self._runtime_error = error
                logging.exception(
                    "[YEAR_FILTER] Could not service RabbitMQ heartbeats for %s",
                    name,
                )
                self._shutdown_event.set()
                try:
                    self.input_queue.stop_consuming()
                except Exception:
                    logging.exception("[YEAR_FILTER] Could not stop data consumer after heartbeat error")
                return
        try:
            self.input_queue.call_later(
                1.0,
                self._service_publisher_connections,
            )
        except Exception as error:
            self._runtime_error = error
            logging.exception("[YEAR_FILTER] Could not schedule RabbitMQ heartbeat servicing")
            self._shutdown_event.set()
            try:
                self.input_queue.stop_consuming()
            except Exception:
                logging.exception("[YEAR_FILTER] Could not stop data consumer after heartbeat error")

    def _consume_control(self):
        exchange = None
        try:
            logging.info("[YEAR_FILTER] Creating YearFilter control input connection")
            exchange = MessageMiddlewareExchangeRabbitMQ(
                MOM_HOST,
                CONTROL_EXCHANGE,
                [f"{CONTROL_EXCHANGE}_{ID}"],
            )
            self.control_input_exchange = exchange
            self._control_ready.set()
            if not self._shutdown_event.is_set():
                logging.info("[YEAR_FILTER] Starting YearFilter control consumer")
                exchange.start_consuming(self.process_control_messsage)
        except Exception as error:
            self._control_error = error
            logging.exception("[YEAR_FILTER] YearFilter control consumer failed")
            self._shutdown_event.set()
            try:
                self.input_queue.stop_consuming()
            except Exception:
                logging.exception("[YEAR_FILTER] Could not stop the data consumer after control failure")
        finally:
            self._control_ready.set()
            if exchange is not None:
                self._close_resource(exchange, "control input exchange")
            logging.info("[YEAR_FILTER] YearFilter control consumer finished")

    def _stop_control_consumer(self):
        thread = self._control_thread
        if thread is None:
            return

        self._control_ready.wait()
        exchange = self.control_input_exchange
        with self._state_lock:
            request_stop = not self._control_stop_requested
            self._control_stop_requested = True
        if request_stop and exchange is not None and thread.is_alive():
            try:
                logging.info("[YEAR_FILTER] Requesting control consumer interruption")
                exchange.stop_consuming()
            except Exception:
                logging.exception("[YEAR_FILTER] Could not request control consumer interruption")

        if thread is not threading.current_thread():
            thread.join()

    def _close_resource(self, resource, name):
        if resource is None:
            return
        try:
            logging.info("[YEAR_FILTER] Closing YearFilter %s", name)
            resource.close()
        except MessageMiddlewareDisconnectedError:
            logging.warning("[YEAR_FILTER] YearFilter %s was already disconnected", name)
        except Exception as error:
            logging.exception("[YEAR_FILTER] Error closing YearFilter %s", name)
            self._cleanup_errors.append(error)

    def _close_main_resources(self):
        with self._state_lock:
            if self._main_resources_closed:
                return
            self._main_resources_closed = True

        for resource, name in (
            (self.input_queue, "input queue"),
            (self.output_queue, "output queue"),
            (self.control_output_exchange, "control output exchange"),
            (self.next_step_queue, "next-step queue"),
        ):
            self._close_resource(resource, name)

    def _raise_cleanup_error(self):
        if self._cleanup_errors:
            raise self._cleanup_errors.pop(0)

    def start(self):
        if threading.get_ident() != self._resource_thread_id:
            raise RuntimeError(
                "YearFilter must be started on the thread that created its RabbitMQ connections"
            )
        with self._state_lock:
            if self._started:
                raise RuntimeError("YearFilter has already been started")
            if self._stop_requested:
                raise RuntimeError("YearFilter has already been stopped")
            self._started = True
            self._data_thread_id = threading.get_ident()
            self._control_thread = threading.Thread(
                target=self._consume_control,
                name="year-filter-control-consumer",
            )
            self._control_thread.start()

        try:
            self.input_queue.call_later(
                1.0,
                self._service_publisher_connections,
            )
            self.input_queue.start_consuming(self.process_data_message)
        except Exception:
            logging.exception("[YEAR_FILTER] YearFilter data consumer failed")
            raise
        finally:
            self._shutdown_event.set()
            try:
                self.input_queue.stop_consuming()
            except Exception:
                logging.exception("[YEAR_FILTER] Could not stop YearFilter data consumer")
            self._stop_control_consumer()
            self._close_main_resources()
            self._data_done.set()
            logging.info("[YEAR_FILTER] YearFilter data consumer finished")

        if self._runtime_error is not None:
            raise self._runtime_error
        if self._control_error is not None:
            raise self._control_error
        self._raise_cleanup_error()

    def stop(self):
        with self._state_lock:
            if (
                not self._started
                and not self._main_resources_closed
                and threading.get_ident() != self._resource_thread_id
            ):
                raise RuntimeError(
                    "YearFilter must be stopped on the connection-owner thread before start"
                )
            first_request = not self._stop_requested
            self._stop_requested = True
            started = self._started
            data_thread_id = self._data_thread_id
            if first_request:
                self._shutdown_event.set()

        if first_request:
            try:
                logging.info("[YEAR_FILTER] Requesting YearFilter data-consumer interruption")
                self.input_queue.stop_consuming()
            except Exception:
                logging.exception("[YEAR_FILTER] Could not request data-consumer interruption")
            self._stop_control_consumer()

        if not started:
            self._close_main_resources()
            self._data_done.set()
        elif threading.get_ident() == data_thread_id:
            return
        else:
            self._data_done.wait()

        self._raise_cleanup_error()

    def handle_sigterm(self, signum, frame):
        logging.info("[YEAR_FILTER] Received SIGTERM signal")
        self.stop()


def main():
    logging.basicConfig(level=logging.INFO)
    year_filter = YearFilter()
    logging.info("[YEAR_FILTER] Iniciado correctamente. Esperando conexiones/mensajes...")
    signal.signal(signal.SIGTERM, year_filter.handle_sigterm)
    signal.signal(signal.SIGINT, year_filter.handle_sigterm)
    try:
        year_filter.start()
    except KeyboardInterrupt:
        logging.info("[YEAR_FILTER] Year filter stopped by user")
    except Exception:
        logging.exception("[YEAR_FILTER] Error starting year filter")
    finally:
        try:
            year_filter.stop()
        except Exception:
            logging.exception("[YEAR_FILTER] Error stopping year filter")
    return 0


if __name__ == "__main__":
    main()

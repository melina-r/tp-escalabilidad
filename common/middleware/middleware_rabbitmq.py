import logging
import pika
import threading
import time
from pika.exceptions import AMQPConnectionError, ConnectionWrongStateError

from .middleware import (
    MessageMiddlewareCloseError,
    MessageMiddlewareDisconnectedError,
    MessageMiddlewareExchange,
    MessageMiddlewareMessageError,
    MessageMiddlewareQueue,
)


HEARTBEAT_SECONDS = 600
SIBLING_SERVICE_INTERVAL_SECONDS = 1.0


class _ConnectionRegistry:
    """Registro de las conexiones abiertas agrupadas por el hilo que las creó.

    pika.BlockingConnection no es thread-safe y sólo atiende sus heartbeats cuando
    alguien la "bombea" (process_data_events) desde su hilo dueño. Una conexión que
    sólo publica y queda ociosa mientras su hilo está bloqueado consumiendo de otra
    conexión no se bombea nunca, y RabbitMQ la cierra por heartbeat vencido.
    Este registro permite que el consumidor de un hilo atienda a sus "hermanas".
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._by_thread = {}

    def register(self, middleware):
        with self._lock:
            self._by_thread.setdefault(middleware.owner_thread_id, []).append(middleware)

    def unregister(self, middleware):
        with self._lock:
            siblings = self._by_thread.get(middleware.owner_thread_id, [])
            if middleware in siblings:
                siblings.remove(middleware)
            if not siblings:
                self._by_thread.pop(middleware.owner_thread_id, None)

    def siblings_of(self, middleware):
        with self._lock:
            return [
                other
                for other in self._by_thread.get(middleware.owner_thread_id, [])
                if other is not middleware
            ]


_registry = _ConnectionRegistry()


class _MessageMiddlewareRabbitMQBase:
    def __init__(self, host):
        self.host = host
        self.queue_name = None
        self.consumer_thread_id = None
        self.owner_thread_id = threading.get_ident()
        self._service_timer = None
        self._consume_error = None
        try:
            logging.info(
                "Creating RabbitMQ connection to %s on thread %s",
                host,
                self.owner_thread_id,
            )
            self.connection = pika.BlockingConnection(
                pika.ConnectionParameters(host=host, heartbeat=HEARTBEAT_SECONDS)
            )
            self.channel = self.connection.channel()
        except AMQPConnectionError:
            raise MessageMiddlewareDisconnectedError()
        except Exception as e:
            raise MessageMiddlewareMessageError() from e
        _registry.register(self)

    def add_callback_threadsafe(self, callback):
        """Agenda `callback` para que corra en el hilo que consume esta conexión."""
        try:
            self.connection.add_callback_threadsafe(callback)
        except AMQPConnectionError as e:
            raise MessageMiddlewareDisconnectedError() from e
        except Exception as e:
            raise MessageMiddlewareMessageError() from e

    def _service_siblings(self):
        """Atiende los heartbeats de las conexiones publicadoras del mismo hilo.

        Corre dentro del loop de consumo (via call_later), así que siempre se ejecuta
        en el hilo dueño de todas las conexiones involucradas.
        """
        self._service_timer = None
        for sibling in _registry.siblings_of(self):
            if sibling.consumer_thread_id is not None or not sibling.connection.is_open:
                continue
            try:
                sibling.connection.process_data_events(time_limit=0)
            except Exception as e:
                logging.exception(
                    "RabbitMQ connection for %s was lost while idle", sibling.queue_name
                )
                self._consume_error = MessageMiddlewareDisconnectedError()
                self._consume_error.__cause__ = e
                self.channel.stop_consuming()
                return
        self._service_timer = self.connection.call_later(
            SIBLING_SERVICE_INTERVAL_SECONDS, self._service_siblings
        )

    def _cancel_sibling_service(self):
        if self._service_timer is None:
            return
        try:
            self.connection.remove_timeout(self._service_timer)
        except Exception:
            logging.debug("Could not cancel sibling heartbeat timer", exc_info=True)
        self._service_timer = None

    def start_consuming(self, on_message_callback):
        self.consumer_thread_id = threading.get_ident()
        self._consume_error = None
        logging.info(
            "Starting RabbitMQ consumer for %s on thread %s",
            self.queue_name,
            self.consumer_thread_id,
        )

        def callback(channel, method, properties, body):
            started_at = time.perf_counter()
            ack = lambda: channel.basic_ack(delivery_tag=method.delivery_tag)
            nack = lambda: channel.basic_nack(
                delivery_tag=method.delivery_tag, requeue=True
            )
            try:
                on_message_callback(body, ack, nack)
            except Exception:
                logging.exception(
                    "Exception while processing a RabbitMQ message from %s",
                    self.queue_name,
                )
                raise
            finally:
                logging.debug(
                    "RabbitMQ callback for %s completed in %.3f seconds",
                    self.queue_name,
                    time.perf_counter() - started_at,
                )

        try:
            # prefetch_count=1 es parte del contrato de EOF (common/utils/eof_token.py):
            # garantiza que una réplica no recibe el token EOF hasta ackear su
            # mensaje anterior. No subirlo sin rediseñar la propagación de EOF.
            self.channel.basic_qos(prefetch_count=1)
            queue_name = self.queue_name
            if queue_name is None:
                raise MessageMiddlewareMessageError(
                    "Cannot consume from a RabbitMQ connection without a queue"
                )
            self.channel.basic_consume(
                queue=queue_name, on_message_callback=callback
            )
            # Sólo se atienden hermanas si consumimos en el hilo dueño: si esta
            # conexión se creó en otro hilo, sus hermanas no son nuestras.
            if self.consumer_thread_id == self.owner_thread_id:
                self._service_timer = self.connection.call_later(
                    SIBLING_SERVICE_INTERVAL_SECONDS, self._service_siblings
                )
            self.channel.start_consuming()
        except AMQPConnectionError:
            raise MessageMiddlewareDisconnectedError()
        except MessageMiddlewareMessageError:
            raise
        except Exception as e:
            raise MessageMiddlewareMessageError() from e
        finally:
            self._cancel_sibling_service()
            logging.info("RabbitMQ consumer for %s finished", self.queue_name)

        if self._consume_error is not None:
            raise self._consume_error

    def stop_consuming(self):
        try:
            if not self.connection or not self.connection.is_open:
                return
            if self.consumer_thread_id == threading.get_ident():
                logging.info("Stopping RabbitMQ consumer for %s", self.queue_name)
                self.channel.stop_consuming()

            else:
                try:
                    logging.info(
                        "Requesting RabbitMQ consumer stop for %s from thread %s",
                        self.queue_name,
                        threading.get_ident(),
                    )
                    self.connection.add_callback_threadsafe(
                        self.channel.stop_consuming
                    )

                except ConnectionWrongStateError:
                    logging.warning(
                        "RabbitMQ connection for %s was already disconnected",
                        self.queue_name,
                        exc_info=True,
                    )
                    return
        except OSError:
            logging.warning(
                "RabbitMQ connection for %s was lost while stopping its consumer",
                self.queue_name,
                exc_info=True,
            )
            return

        except AMQPConnectionError:
            raise MessageMiddlewareDisconnectedError()
        except Exception as e:
            raise MessageMiddlewareMessageError() from e

    def close(self):
        _registry.unregister(self)
        try:
            if not self.connection:
                return
            if not self.connection.is_open:
                logging.info(
                    "RabbitMQ connection for %s was already closed",
                    self.queue_name,
                )
                return
            logging.info(
                "Closing RabbitMQ connection for %s on thread %s",
                self.queue_name,
                threading.get_ident(),
            )
            self.connection.close()

        except (OSError, ConnectionWrongStateError):
            logging.warning(
                "RabbitMQ connection for %s was lost while closing",
                self.queue_name,
                exc_info=True,
            )
            return
        except AMQPConnectionError:
            raise MessageMiddlewareDisconnectedError()
        except Exception as e:
            raise MessageMiddlewareCloseError() from e


class MessageMiddlewareQueueRabbitMQ(_MessageMiddlewareRabbitMQBase, MessageMiddlewareQueue):
    def __init__(self, host, queue_name):
        super().__init__(host)
        self.queue_name = queue_name
        try:
            self.channel.queue_declare(queue=queue_name, durable=True)
        except AMQPConnectionError:
            raise MessageMiddlewareDisconnectedError()
        except Exception as e:
            raise MessageMiddlewareMessageError() from e

    def send(self, message):
        try:
            self.channel.basic_publish(
                exchange="",
                routing_key=self.queue_name,
                body=message,
                properties=pika.BasicProperties(
                    delivery_mode=pika.DeliveryMode.Persistent
                ),
            )
        except AMQPConnectionError:
            raise MessageMiddlewareDisconnectedError()
        except Exception as e:
            raise MessageMiddlewareMessageError() from e


class MessageMiddlewareExchangeRabbitMQ(_MessageMiddlewareRabbitMQBase, MessageMiddlewareExchange):
    def __init__(self, host, exchange_name, routing_keys):
        super().__init__(host)
        self.exchange_name = exchange_name
        self.routing_keys = routing_keys
        try:
            self.channel.exchange_declare(
                exchange=self.exchange_name, exchange_type="topic"
            )

        except AMQPConnectionError:
            raise MessageMiddlewareDisconnectedError()
        except Exception as e:
            raise MessageMiddlewareMessageError() from e

    def start_consuming(self, on_message_callback):
        try:
            if self.queue_name is None:
                result = self.channel.queue_declare("", exclusive=True)
                self.queue_name = result.method.queue
            
            for routing_key in self.routing_keys:
                self.channel.queue_bind(
                    exchange=self.exchange_name,
                    queue=self.queue_name,
                    routing_key=routing_key,
                )
            super().start_consuming(on_message_callback)
        except AMQPConnectionError:
            raise MessageMiddlewareDisconnectedError()
        except (MessageMiddlewareDisconnectedError, MessageMiddlewareMessageError):
            raise
        except Exception as e:
            raise MessageMiddlewareMessageError() from e
    
    def send(self, message, routing_key=None):
        keys = [routing_key] if routing_key is not None else self.routing_keys
        try:
            for routing_key in keys:
                self.channel.basic_publish(
                    exchange=self.exchange_name, routing_key=routing_key, body=message
                )
        except AMQPConnectionError:
            raise MessageMiddlewareDisconnectedError()
        except Exception as e:
            raise MessageMiddlewareMessageError() from e

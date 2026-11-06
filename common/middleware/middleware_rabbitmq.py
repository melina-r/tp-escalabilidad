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


class _MessageMiddlewareRabbitMQBase:
    def __init__(self, host):
        self.host = host
        self.queue_name = None
        self.consumer_thread_id = None
        self.owner_thread_id = threading.get_ident()
        try:
            logging.info(
                "Creating RabbitMQ connection to %s on thread %s",
                host,
                self.owner_thread_id,
            )
            self.connection = pika.BlockingConnection(
                pika.ConnectionParameters(host=host, heartbeat=600)
            )
            self.channel = self.connection.channel()
        except AMQPConnectionError:
            raise MessageMiddlewareDisconnectedError()
        except Exception as e:
            raise MessageMiddlewareMessageError() from e

    def _ensure_owner_thread(self):
        if threading.get_ident() != self.owner_thread_id:
            raise MessageMiddlewareMessageError(
                "RabbitMQ connection used from a thread other than its owner"
            )

    def add_callback_threadsafe(self, callback):
        try:
            self.connection.add_callback_threadsafe(callback)
        except AMQPConnectionError as e:
            raise MessageMiddlewareDisconnectedError() from e
        except Exception as e:
            raise MessageMiddlewareMessageError() from e

    def call_later(self, delay, callback):
        self._ensure_owner_thread()
        try:
            return self.connection.call_later(delay, callback)
        except AMQPConnectionError as e:
            raise MessageMiddlewareDisconnectedError() from e
        except Exception as e:
            raise MessageMiddlewareMessageError() from e

    def process_data_events(self):
        self._ensure_owner_thread()
        try:
            if not self.connection.is_open:
                raise MessageMiddlewareDisconnectedError()
            self.connection.process_data_events(time_limit=0)
        except AMQPConnectionError as e:
            raise MessageMiddlewareDisconnectedError() from e
        except MessageMiddlewareDisconnectedError:
            raise
        except Exception as e:
            raise MessageMiddlewareMessageError() from e

    def start_consuming(self, on_message_callback):
        self.consumer_thread_id = threading.get_ident()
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
            self.channel.basic_qos(prefetch_count=1)
            queue_name = self.queue_name
            if queue_name is None:
                raise MessageMiddlewareMessageError(
                    "Cannot consume from a RabbitMQ connection without a queue"
                )
            self.channel.basic_consume(
                queue=queue_name, on_message_callback=callback
            )
            self.channel.start_consuming()
        except AMQPConnectionError:
            raise MessageMiddlewareDisconnectedError()
        except Exception as e:
            raise MessageMiddlewareMessageError() from e
        finally:
            logging.info("RabbitMQ consumer for %s finished", self.queue_name)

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

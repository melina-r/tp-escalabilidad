import pika
import threading

from .middleware import (
    MessageMiddlewareCloseError,
    MessageMiddlewareDisconnectedError,
    MessageMiddlewareExchange,
    MessageMiddlewareMessageError,
    MessageMiddlewareQueue,
)


class _MessageMiddlewareRabbitMQBase:
    def __init__(self, host, publisher_confirms=False):
        self.host = host
        self.queue_name = None
        self.consumer_thread_id = None
        try:
            self.connection = pika.BlockingConnection(
                pika.ConnectionParameters(host=host)
            )
            self.channel = self.connection.channel()
            if publisher_confirms:
                self.channel.confirm_delivery()
        except pika.exceptions.AMQPConnectionError:
            raise MessageMiddlewareDisconnectedError()
        except Exception as e:
            raise MessageMiddlewareMessageError() from e

    def start_consuming(self, on_message_callback):
        self.consumer_thread_id = threading.get_ident()

        def callback(channel, method, properties, body):
            ack = lambda: channel.basic_ack(delivery_tag=method.delivery_tag)
            nack = lambda: channel.basic_nack(
                delivery_tag=method.delivery_tag, requeue=True
            )
            on_message_callback(body, ack, nack)

        try:
            self.channel.basic_qos(prefetch_count=1)
            self.channel.basic_consume(
                queue=self.queue_name, on_message_callback=callback
            )
            self.channel.start_consuming()
        except pika.exceptions.AMQPConnectionError:
            raise MessageMiddlewareDisconnectedError()
        except Exception as e:
            raise MessageMiddlewareMessageError() from e

    def stop_consuming(self):
        try:
            if not self.connection or not self.connection.is_open:
                return
            if self.consumer_thread_id == threading.get_ident():
                self.channel.stop_consuming()

            else:
                try:
                    self.connection.add_callback_threadsafe(
                        self.channel.stop_consuming
                    )

                except pika.exceptions.ConnectionWrongStateError:
                    return
        except OSError:
            return

        except pika.exceptions.AMQPConnectionError:
            raise MessageMiddlewareDisconnectedError()
        except Exception as e:
            raise MessageMiddlewareMessageError() from e

    def close(self):
        try:
            if self.connection and self.connection.is_open:
                self.connection.close()

        except (OSError, pika.exceptions.ConnectionWrongStateError):
            return
        except pika.exceptions.AMQPConnectionError:
            raise MessageMiddlewareDisconnectedError()
        except Exception as e:
            raise MessageMiddlewareCloseError() from e


class MessageMiddlewareQueueRabbitMQ(_MessageMiddlewareRabbitMQBase, MessageMiddlewareQueue):
    def __init__(self, host, queue_name, publisher_confirms=False):
        super().__init__(host, publisher_confirms)
        self.queue_name = queue_name
        try:
            self.channel.queue_declare(queue=queue_name, durable=True)
        except pika.exceptions.AMQPConnectionError:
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
        except pika.exceptions.AMQPConnectionError:
            raise MessageMiddlewareDisconnectedError()
        except Exception as e:
            raise MessageMiddlewareMessageError() from e


class MessageMiddlewareExchangeRabbitMQ(_MessageMiddlewareRabbitMQBase, MessageMiddlewareExchange):
    def __init__(self, host, exchange_name, routing_keys, publisher_confirms=False):
        super().__init__(host, publisher_confirms)
        self.exchange_name = exchange_name
        self.routing_keys = routing_keys
        try:
            self.channel.exchange_declare(
                exchange=self.exchange_name, exchange_type="topic"
            )

        except pika.exceptions.AMQPConnectionError:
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
        except pika.exceptions.AMQPConnectionError:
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
        except pika.exceptions.AMQPConnectionError:
            raise MessageMiddlewareDisconnectedError()
        except Exception as e:
            raise MessageMiddlewareMessageError() from e

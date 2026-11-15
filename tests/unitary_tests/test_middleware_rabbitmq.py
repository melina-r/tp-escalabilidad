import threading

import pytest

from common.middleware import middleware_rabbitmq as mw
from common.middleware.middleware import MessageMiddlewareDisconnectedError


class FakeChannel:
    def __init__(self, connection):
        self.connection = connection
        self.consuming = False

    def queue_declare(self, **kwargs):
        pass

    def basic_qos(self, **kwargs):
        pass

    def basic_consume(self, **kwargs):
        pass

    def start_consuming(self):
        # Simula el loop de pika: corre los timers agendados hasta que se pida parar.
        self.consuming = True
        while self.consuming and self.connection.timers:
            self.connection.timers.pop(0)()

    def stop_consuming(self):
        self.consuming = False


class FakeBlockingConnection:
    def __init__(self, params):
        self.is_open = True
        self.timers = []
        self.processed_events = 0
        self.fail_on_process = False
        self.created_thread = threading.get_ident()
        self._channel = FakeChannel(self)

    def channel(self):
        return self._channel

    def call_later(self, delay, callback):
        self.timers.append(callback)
        return callback

    def remove_timeout(self, timer):
        if timer in self.timers:
            self.timers.remove(timer)

    def process_data_events(self, time_limit=None):
        assert threading.get_ident() == self.created_thread
        if self.fail_on_process:
            raise OSError("connection reset")
        self.processed_events += 1

    def close(self):
        self.is_open = False


@pytest.fixture
def fake_pika(monkeypatch):
    monkeypatch.setattr(mw.pika, "BlockingConnection", FakeBlockingConnection)


def _stop_after(consumer, ticks):
    """Detiene el consumo luego de `ticks` ejecuciones del servicio de hermanas."""
    original = consumer._service_siblings
    count = {"n": 0}

    def wrapped():
        count["n"] += 1
        original()
        if count["n"] >= ticks:
            consumer.channel.stop_consuming()

    consumer._service_siblings = wrapped
    return wrapped


def test_consumer_services_idle_publishers_of_its_thread(fake_pika):
    consumer = mw.MessageMiddlewareQueueRabbitMQ("host", "input")
    publisher = mw.MessageMiddlewareQueueRabbitMQ("host", "output")
    _stop_after(consumer, ticks=3)

    consumer.start_consuming(lambda body, ack, nack: None)

    assert publisher.connection.processed_events == 3
    assert consumer.connection.processed_events == 0
    consumer.close()
    publisher.close()


def test_closed_publishers_are_not_serviced(fake_pika):
    consumer = mw.MessageMiddlewareQueueRabbitMQ("host", "input")
    publisher = mw.MessageMiddlewareQueueRabbitMQ("host", "output")
    publisher.close()
    _stop_after(consumer, ticks=2)

    consumer.start_consuming(lambda body, ack, nack: None)

    assert publisher.connection.processed_events == 0
    consumer.close()


def test_lost_publisher_stops_consumer_with_disconnected_error(fake_pika):
    consumer = mw.MessageMiddlewareQueueRabbitMQ("host", "input")
    publisher = mw.MessageMiddlewareQueueRabbitMQ("host", "output")
    publisher.connection.fail_on_process = True

    with pytest.raises(MessageMiddlewareDisconnectedError):
        consumer.start_consuming(lambda body, ack, nack: None)

    consumer.close()
    publisher.close()

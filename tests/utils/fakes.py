from typing import Any

from common.protocol.partial_results import from_bytes


class FakeConnection:
    """Simula la conexión pika: encola callbacks threadsafe para correrlos después."""

    def __init__(self):
        self._callbacks = []

    def add_callback_threadsafe(self, callback):
        self._callbacks.append(callback)

    def run_callbacks(self):
        while self._callbacks:
            self._callbacks.pop(0)()


class FakeQueue:
    """Sustituto de MessageMiddlewareQueueRabbitMQ para capturar mensajes salientes."""

    def __init__(self):
        self.sent_bytes: list[bytes] = []
        self.connection = FakeConnection()

    def send(self, message: bytes) -> None:
        self.sent_bytes.append(message)

    @property
    def sent_objects(self) -> list[Any]:
        """Deserializa automáticamente los bytes capturados."""
        return [from_bytes(b) for b in self.sent_bytes]

    def close(self) -> None:
        pass


class FakeAckHandler:
    """Capturador de llamadas a ack/nack."""

    def __init__(self):
        self.acked = False
        self.nacked = False

    def ack(self) -> None:
        self.acked = True

    def nack(self) -> None:
        self.nacked = True

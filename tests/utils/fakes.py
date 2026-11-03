# tests/fakes.py
from typing import Any

from common.protocol.partial_results import from_bytes


class FakeQueue:
    """Sustituto de MessageMiddlewareQueueRabbitMQ para capturar mensajes salientes."""

    def __init__(self):
        self.sent_bytes: list[bytes] = []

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

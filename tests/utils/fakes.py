from typing import Any

from common.protocol.partial_results import from_bytes


class FakeQueue:
    """Sustituto de MessageMiddlewareQueueRabbitMQ para capturar mensajes salientes."""

    def __init__(self):
        self.sent_bytes: list[bytes] = []
        self.routing_keys: list[str | None] = []  # uno por send, alineado con sent_bytes
        self._callbacks = []

    def add_callback_threadsafe(self, callback):
        """Encola el callback como lo haría el middleware real."""
        self._callbacks.append(callback)

    def run_callbacks(self):
        """Simula que el loop de consumo ejecuta los callbacks agendados."""
        while self._callbacks:
            self._callbacks.pop(0)()

    def send(self, message: bytes, routing_key: str | None = None) -> None:
        self.sent_bytes.append(message)
        self.routing_keys.append(routing_key)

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

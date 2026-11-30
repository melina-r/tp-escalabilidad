import os
import pickle
from typing import Any, Callable

from .atomic import atomic_write
from .wal import WAL

SNAPSHOT_FILE = "snapshot.bin"
WAL_FILE = "wal.log"


class StateStore:
    """Estado durable de un cliente en un nodo stateful: snapshot + WAL."""

    def __init__(self, dir_path: str) -> None:
        self._snapshot_path = os.path.join(dir_path, SNAPSHOT_FILE)
        self._wal = WAL(os.path.join(dir_path, WAL_FILE))
        self._processed_ids: set[str] = set()

    def recover(self, initial_state: Any, apply: Callable[[Any, bytes], Any]) -> Any:
        """Devuelve el estado del snapshot con los registros posteriores del WAL
        aplicados, cada batch_id a lo sumo una vez."""
        state = initial_state
        self._processed_ids = set()
        try:
            with open(self._snapshot_path, "rb") as f:
                state, self._processed_ids = pickle.load(f)
        except FileNotFoundError:
            pass

        self._wal.recover()
        for batch_id, payload in self._wal.replay():
            if batch_id not in self._processed_ids:
                state = apply(state, payload)
                self._processed_ids.add(batch_id)
        return state

    def is_processed(self, batch_id: str) -> bool:
        return batch_id in self._processed_ids

    def log(self, batch_id: str, payload: bytes) -> None:
        """Persiste el batch de forma durable (append + fsync). Llamar antes de ackear."""
        self._wal.append(batch_id, payload)
        self._wal.sync()
        self._processed_ids.add(batch_id)

    def checkpoint(self, state: Any) -> None:
        """Guarda `state` como snapshot y vacía el WAL.

        El orden (snapshot primero, reset después) es lo que hace correcto el
        recovery ante una caída en cualquier punto.
        """
        atomic_write(self._snapshot_path, pickle.dumps((state, self._processed_ids)))
        self._wal.reset()

    def close(self) -> None:
        self._wal.close()

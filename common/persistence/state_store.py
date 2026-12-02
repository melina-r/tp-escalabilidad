import os
import struct
from typing import Iterator, Protocol

from .atomic import atomic_write
from .wal import ID_LEN, WAL, CorruptRecordError, decode_body, encode, read_record

SNAPSHOT_FILE = "snapshot.bin"
WAL_FILE = "wal.log"

SNAPSHOT_HEADER = struct.Struct("!QI")  # [ offset, cantidad de ids ]


class PersistentState(Protocol):
    """Contrato del estado que guarda un StateStore."""

    def apply(self, payload: bytes) -> None:
        """Aplica un registro del WAL."""

    def to_bytes(self) -> bytes: ...

    @staticmethod
    def from_bytes(data: bytes) -> "PersistentState": ...


class StateStore:
    """Estado durable de un cliente en un nodo stateful: snapshot + WAL.

    Uso típico:
        store = StateStore(f"/state/{node}/{client}")
        state = store.recover(MeanState())
        # por cada batch:
        if not store.is_processed(batch_id):
            state.apply(payload)
            store.log(batch_id, payload)   # durable antes de ackear
        # cada tanto:
        store.checkpoint(state)

    Con `keep_log=True` el WAL es append-only: checkpoint() no lo vacía y el
    snapshot guarda el offset hasta donde está aplicado. Sirve para nodos que
    necesitan releer todo el log al final (iter_log()), como MeanAggregation.

    Formato del snapshot: un único registro con el framing del WAL
    ([len][crc][id][body]), cuyo body es binario:
        [offset u64][n_ids u32] ([id_len u32][id utf-8]) * n_ids [estado]
    El estado son los bytes de state.to_bytes(), hasta el final del body.
    """

    def __init__(self, dir_path: str, keep_log: bool = False) -> None:
        self._snapshot_path = os.path.join(dir_path, SNAPSHOT_FILE)
        self._wal = WAL(os.path.join(dir_path, WAL_FILE))
        self._keep_log = keep_log
        self._processed_ids: set[str] = set()

    def recover(self, initial_state: PersistentState) -> PersistentState:
        """Devuelve el estado del snapshot con los registros del WAL posteriores
        al offset del snapshot aplicados, cada batch_id a lo sumo una vez."""
        state = initial_state
        self._processed_ids = set()
        offset = 0
        try:
            offset, self._processed_ids, state_bytes = self._load_snapshot()
            state = type(initial_state).from_bytes(state_bytes)
        except FileNotFoundError:
            pass

        self._wal.recover()
        for batch_id, payload in self._wal.replay(start=offset):
            if batch_id not in self._processed_ids:
                state.apply(payload)
                self._processed_ids.add(batch_id)
        return state

    def is_processed(self, batch_id: str) -> bool:
        return batch_id in self._processed_ids

    def log(self, batch_id: str, payload: bytes) -> None:
        """Persiste el batch de forma durable (append + fsync). Llamar antes de ackear."""
        self._wal.append(batch_id, payload)
        self._wal.sync()
        self._processed_ids.add(batch_id)

    def checkpoint(self, state: PersistentState) -> None:
        """Guarda `state` como snapshot y, si keep_log=False, vacía el WAL.

        Sin keep_log, el orden (snapshot primero, reset después) hace correcto
        el recovery ante una caída en cualquier punto.

        Con keep_log, el snapshot guarda offset = tamaño del WAL: todo lo
        anterior ya está aplicado y recover() replaya sólo lo posterior. Como
        log() siempre hace fsync, el offset nunca cae a mitad de un registro.

        processed_ids va en el mismo archivo que el estado porque dos archivos
        no se pueden reemplazar atómicamente juntos.
        """
        offset = self._wal.size() if self._keep_log else 0
        parts = [SNAPSHOT_HEADER.pack(offset, len(self._processed_ids))]
        for batch_id in sorted(self._processed_ids):
            id_bytes = batch_id.encode("utf-8")
            parts.append(ID_LEN.pack(len(id_bytes)) + id_bytes)
        parts.append(state.to_bytes())
        atomic_write(self._snapshot_path, encode("snapshot", b"".join(parts)))
        if not self._keep_log:
            self._wal.reset()

    def _load_snapshot(self) -> tuple[int, set[str], bytes]:
        """Lee y valida el snapshot: (offset, processed_ids, bytes del estado).

        Si está corrupto lanza CorruptRecordError en vez de arrancar vacío: eso
        perdería el estado sin avisar.
        """
        with open(self._snapshot_path, "rb") as file:
            size = os.fstat(file.fileno()).st_size
            record = read_record(file, size)
            if record is None or file.tell() != size:
                raise CorruptRecordError(f"invalid snapshot {self._snapshot_path}")
        _, body = decode_body(record)

        if len(body) < SNAPSHOT_HEADER.size:
            raise CorruptRecordError("snapshot shorter than its header")
        offset, n_ids = SNAPSHOT_HEADER.unpack_from(body)
        pos = SNAPSHOT_HEADER.size
        ids = set()
        for _ in range(n_ids):
            if pos + ID_LEN.size > len(body):
                raise CorruptRecordError(f"snapshot id header past end at {pos}")
            (id_len,) = ID_LEN.unpack_from(body, pos)
            pos += ID_LEN.size
            if pos + id_len > len(body):
                raise CorruptRecordError(f"snapshot id past end at {pos}")
            ids.add(body[pos:pos + id_len].decode("utf-8"))
            pos += id_len
        return offset, ids, body[pos:]

    def iter_log(self, start: int = 0) -> Iterator[tuple[str, bytes]]:
        """(batch_id, payload) del WAL desde el offset `start`, en streaming.
        Llamar después de recover()."""
        return self._wal.replay(start)

    def log_size(self) -> int:
        """Offset donde termina el último registro."""
        return self._wal.size()

    def close(self) -> None:
        self._wal.close()

import logging
import os
import struct
import zlib

HEADER = struct.Struct("!II") # [ len, crc]
ID_LEN = struct.Struct("!I") # [ batch_id ]


def _encode(batch_id: str, payload: bytes) -> bytes:
    """Codifica un batch de mensajes para escribirlo en el WAL."""
    batch_id_bytes = batch_id.encode("utf-8")
    body = ID_LEN.pack(len(batch_id_bytes)) + batch_id_bytes + payload
    return HEADER.pack(len(body),  zlib.crc32(body)) + body

def _decode_body(body: bytes) -> tuple[str, bytes]:
    """Decodifica el cuerpo de un batch de mensajes."""
    id_len = ID_LEN.unpack(body[:ID_LEN.size])[0]
    batch_id = body[ID_LEN.size:ID_LEN.size + id_len].decode("utf-8")
    payload = body[ID_LEN.size + id_len:]
    return batch_id, payload

class WAL:
    def __init__(self, path: str) -> None:
        self.path = path
        self._file = None

    def replay(self, start=0) -> list[tuple[str, bytes]]:
        """Reproduce los registros del WAL desde el offset `start`. Devuelve una lista de tuplas (batch_id, payload)."""
        try:
            file = open(self.path, "r+b")
        except FileNotFoundError:
            return []

        file.seek(start)
        offset = start
        batches = []

        header_bytes = file.read(HEADER.size)
        while header_bytes:
            if len(header_bytes) < HEADER.size:
                logging.warning(f"Corrupted WAL: incomplete header at offset {offset}")
                break

            length, crc = HEADER.unpack(header_bytes)

            if length <= 0 or length > os.path.getsize(self.path):
                logging.warning(f"Corrupted WAL: invalid length {length} at offset {offset}")
                break

            body = file.read(length)
            if len(body) < length:
                logging.warning(f"Corrupted WAL: incomplete body at offset {offset + HEADER.size}")
                break

            if zlib.crc32(body) != crc:
                logging.warning(f"Corrupted WAL: CRC mismatch at offset {offset}")
                break

            batch_id, payload = _decode_body(body)

            batches.append((batch_id, payload))

            offset += HEADER.size + length
            header_bytes = file.read(HEADER.size)

        if offset < os.path.getsize(self.path):
            file.truncate(offset)
            file.flush()
            os.fsync(file.fileno())

        file.close()
        return batches

    def _open(self) -> None:
        if self._file is None:
            try:
                self._file = open(self.path, "ab")
            except FileNotFoundError:
                os.makedirs(os.path.dirname(self.path), exist_ok=True)
                self._file = open(self.path, "ab")

    def append(self, batch_id: str, payload: bytes) -> None:
        """Agrega un registro. No es durable hasta llamar a sync()."""
        self._open()
        self._file.write(_encode(batch_id, payload))

    def sync(self) -> None:
        """Hace durables todos los append previos. Llamar antes de ackear."""
        if self._file is None:
            return
        self._file.flush()
        os.fsync(self._file.fileno())

    def reset(self) -> None:
        """Vacía el WAL de forma durable. Se llama después de un checkpoint."""
        self._open()
        self._file.truncate(0)
        self._file.flush()
        os.fsync(self._file.fileno())

    def close(self) -> None:
        if self._file is not None:
            self._file.close()
            self._file = None

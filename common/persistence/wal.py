import logging
import os
import struct
import zlib
from collections.abc import Iterator
from typing import BinaryIO, Optional

HEADER = struct.Struct("!II")  # [ len, crc]
ID_LEN = struct.Struct("!I")  # [ batch_id ]


class CorruptRecordError(ValueError):
    """Un registro del WAL está incompleto o no pasa el chequeo de CRC."""


class WALWriteError(OSError):
    """Error al escribir en el WAL."""


def encode(batch_id: str, payload: bytes) -> bytes:
    """Codifica un batch de mensajes para escribirlo en el WAL."""
    batch_id_bytes = batch_id.encode("utf-8")
    body = ID_LEN.pack(len(batch_id_bytes)) + batch_id_bytes + payload
    return HEADER.pack(len(body), zlib.crc32(body)) + body


def decode_body(body: bytes) -> tuple[str, bytes]:
    """Decodifica el cuerpo de un batch de mensajes."""
    id_len = ID_LEN.unpack(body[: ID_LEN.size])[0]
    batch_id = body[ID_LEN.size : ID_LEN.size + id_len].decode("utf-8")
    payload = body[ID_LEN.size + id_len :]
    return batch_id, payload


def read_record(file: BinaryIO, file_size: int) -> Optional[bytes]:
    """Lee el registro que empieza en la posición actual de `file`.

    Devuelve el body validado, o None si `file` está justo al final (no quedan
    registros). Lanza CorruptRecordError si el registro está incompleto o
    corrupto. Es la única validación del formato: la usan recover(), para saber
    dónde truncar, y replay(), para no devolver nunca basura.
    """
    offset = file.tell()
    header_bytes = file.read(HEADER.size)
    if not header_bytes:
        return None
    if len(header_bytes) < HEADER.size:
        raise CorruptRecordError(f"incomplete header at offset {offset}")

    length, crc = HEADER.unpack(header_bytes)
    if length < ID_LEN.size or length > file_size:
        raise CorruptRecordError(f"invalid length {length} at offset {offset}")

    body = file.read(length)
    if len(body) < length:
        raise CorruptRecordError(f"incomplete body at offset {offset + HEADER.size}")
    if zlib.crc32(body) != crc:
        raise CorruptRecordError(f"CRC mismatch at offset {offset}")
    return body


class WAL:
    def __init__(self, path: str) -> None:
        self.path = path
        self._file = None

    def size(self) -> int:
        """Devuelve la cantidad de bytes escritos en el WAL."""
        if self._file is not None:
            return os.fstat(self._file.fileno()).st_size

        try:
            return os.path.getsize(self.path)
        except FileNotFoundError:
            return 0

    def recover(self) -> int:
        """Valida el WAL desde el principio y trunca la cola corrupta.

        Llamar una vez al arrancar, antes de replay() y append(). La basura al
        final sólo puede ser un registro escrito a medias por una caída, así que
        es seguro descartarla. Devuelve el offset donde termina el último
        registro válido (0 si el archivo no existe).
        """
        try:
            file = open(self.path, "r+b")
        except FileNotFoundError:
            return 0

        with file:
            file_size = os.fstat(file.fileno()).st_size
            offset = 0
            try:
                while read_record(file, file_size) is not None:
                    offset = file.tell()
            except CorruptRecordError as e:
                logging.warning("Corrupted WAL %s, truncating: %s", self.path, e)

            if offset < file_size:
                file.truncate(offset)
                file.flush()
                os.fsync(file.fileno())
        return offset

    def replay(self, start: int = 0) -> Iterator[tuple[str, bytes]]:
        """Genera los registros (batch_id, payload) desde el offset `start`.

        No carga el archivo en memoria ni lo modifica nunca. Asume que recover()
        ya limpió la cola: si igual encuentra un registro roto (por ejemplo, un
        `start` que cae a mitad de un registro) lanza CorruptRecordError en vez
        de devolver basura.
        """
        try:
            file = open(self.path, "rb")
        except FileNotFoundError:
            return

        with file:
            file_size = os.fstat(file.fileno()).st_size
            file.seek(start)
            body = read_record(file, file_size)
            while body is not None:
                yield decode_body(body)
                body = read_record(file, file_size)

    def _open(self) -> None:
        if self._file is None:
            try:
                # Abrimos sin buffer para que si hay un error se pueda
                # truncar el archivo y no quede basura en el buffer.
                self._file = open(self.path, "ab", buffering=0)
            except FileNotFoundError:
                os.makedirs(os.path.dirname(self.path), exist_ok=True)
                self._file = open(self.path, "ab", buffering=0)

    def append(self, batch_id: str, payload: bytes) -> None:
        """
        Agrega un registro. No es durable hasta llamar a sync().

        Si lanza una excepción, no ackear el mensaje y terminar el
        proceso: el WAL puede haber quedado con un registro a medias
        """

        data = encode(batch_id, payload)
        bytes_total = 0
        bytes_written = 0

        try:
            self._open()
            while bytes_total < len(data):
                bytes_written = self._file.write(data[bytes_total:])
                if bytes_written == 0:
                    raise WALWriteError("Error writing to WAL")
                bytes_total += bytes_written
        except OSError as e:
            if self._file is not None:
                self._file.close()
                self._file = None

            try:
                self.recover()
            except OSError as e2:
                raise WALWriteError(
                    f"Error recovering WAL after write error: {e2}"
                ) from e

            raise WALWriteError(f"Error writing to WAL: {e}; file truncated") from e

    def sync(self) -> None:
        """Hace durables todos los append previos. Llamar antes de ackear."""
        if self._file is None:
            return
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

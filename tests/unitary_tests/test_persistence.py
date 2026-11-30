"""Tests de common/persistence."""
import os
import zlib

import pytest

from common.persistence import WAL, atomic_write
from common.persistence import atomic as atomic_module
from common.persistence.wal import HEADER, ID_LEN, _encode


def test_atomic_write_roundtrip(tmp_path):
    path = tmp_path / "snapshot.bin"
    atomic_write(str(path), b"\x00\x01estado\xff")
    assert path.read_bytes() == b"\x00\x01estado\xff"


def test_atomic_write_overwrites_existing_file(tmp_path):
    path = tmp_path / "snapshot.bin"
    path.write_bytes(b"contenido viejo bastante mas largo")
    atomic_write(str(path), b"nuevo")
    assert path.read_bytes() == b"nuevo"


def test_atomic_write_ignores_leftover_tmp(tmp_path):
    path = tmp_path / "snapshot.bin"
    tmp = tmp_path / "snapshot.bin.tmp"
    tmp.write_bytes(b"basura de una caida anterior")
    atomic_write(str(path), b"bueno")
    assert path.read_bytes() == b"bueno"
    assert not tmp.exists()


def test_atomic_write_empty_data(tmp_path):
    path = tmp_path / "snapshot.bin"
    atomic_write(str(path), b"")
    assert path.exists()
    assert path.read_bytes() == b""


def test_atomic_write_failure_keeps_original(tmp_path, monkeypatch):
    path = tmp_path / "snapshot.bin"
    path.write_bytes(b"original")

    def failing_fsync(fd):
        raise OSError("disco lleno")

    monkeypatch.setattr(os, "fsync", failing_fsync)
    with pytest.raises(OSError):
        atomic_write(str(path), b"nuevo")
    assert path.read_bytes() == b"original"

def test_atomic_write_non_existent_directory(tmp_path):
    path = tmp_path / "subdir" / "snapshot.bin"
    atomic_write(str(path), b"contenido")
    assert path.read_bytes() == b"contenido"



def _record_fsync_dir(monkeypatch):
    synced = []
    monkeypatch.setattr(atomic_module, "fsync_dir", lambda d: synced.append(os.path.abspath(d)))
    return synced


# ---------------------------------------------------------------- WAL
#
# Contrato:
#   - recover(): valida el archivo desde el offset 0, trunca la cola corrupta
#     (con fsync) y devuelve el offset donde termina el último registro válido.
#     Si el archivo no existe devuelve 0.
#   - replay(start): generador de (batch_id, payload) desde `start`. No trunca
#     nunca. Asume que recover() ya se llamó; si encuentra un registro roto
#     lanza ValueError.

RECORDS = [("gateway/1.0", b"uno"), ("gateway/2.0", b"dos"), ("gateway/3.0", b"tres")]


def _write_wal(path, records):
    wal = WAL(str(path))
    for batch_id, payload in records:
        wal.append(batch_id, payload)
    wal.sync()
    wal.close()


def _end_of(records):
    """Offset donde termina el último de `records` en el archivo."""
    return sum(len(_encode(b, p)) for b, p in records)


def _recover_and_replay(path, start=0):
    """Lo que hace un nodo al arrancar: recover() y después recorrer replay()."""
    wal = WAL(str(path))
    wal.recover()
    return list(wal.replay(start=start))


# --------------------------------------------------- formato y roundtrip


def test_wal_missing_file(tmp_path):
    wal = WAL(str(tmp_path / "wal.log"))
    assert wal.recover() == 0
    assert list(wal.replay()) == []


def test_wal_roundtrip(tmp_path):
    path = tmp_path / "wal.log"
    _write_wal(path, RECORDS)
    assert _recover_and_replay(path) == RECORDS


def test_wal_creates_missing_directory(tmp_path):
    path = tmp_path / "count_aggregation_0" / "client_1" / "wal.log"
    _write_wal(path, RECORDS[:1])
    assert _recover_and_replay(path) == RECORDS[:1]


@pytest.mark.parametrize("payload", [b"a\nb", b"a\r\nb", b"\x00\xff", b""])
def test_wal_binary_safe_payloads(tmp_path, payload):
    path = tmp_path / "wal.log"
    _write_wal(path, [("id", payload)])
    assert _recover_and_replay(path) == [("id", payload)]


def test_wal_non_ascii_id(tmp_path):
    path = tmp_path / "wal.log"
    _write_wal(path, [("gateway/ñandú.1", b"x")])
    assert _recover_and_replay(path) == [("gateway/ñandú.1", b"x")]

# --------------------------------------------------------------- recover


def test_wal_recover_returns_end_of_clean_file(tmp_path):
    path = tmp_path / "wal.log"
    _write_wal(path, RECORDS)
    assert WAL(str(path)).recover() == _end_of(RECORDS)
    assert path.stat().st_size == _end_of(RECORDS)


def test_wal_recover_empty_file(tmp_path):
    path = tmp_path / "wal.log"
    path.write_bytes(b"")
    assert WAL(str(path)).recover() == 0


def test_wal_truncated_at_every_byte_of_last_record(tmp_path):
    path = tmp_path / "wal.log"
    good_end = _end_of(RECORDS[:2])
    last_len = len(_encode(*RECORDS[2]))
    for cut in range(1, last_len):
        path.unlink(missing_ok=True)
        _write_wal(path, RECORDS)
        with open(path, "r+b") as f:
            f.truncate(good_end + cut)

        wal = WAL(str(path))
        assert wal.recover() == good_end, f"corte en +{cut}"
        assert path.stat().st_size == good_end, f"corte en +{cut}"
        assert list(wal.replay()) == RECORDS[:2], f"corte en +{cut}"


def test_wal_append_after_truncation_has_no_garbage_in_between(tmp_path):
    path = tmp_path / "wal.log"
    _write_wal(path, RECORDS)
    with open(path, "r+b") as f:
        f.truncate(_end_of(RECORDS[:2]) + 5)

    wal = WAL(str(path))
    wal.recover()
    wal.append("gateway/4.0", b"cuatro")
    wal.sync()
    wal.close()

    assert _recover_and_replay(path) == RECORDS[:2] + [("gateway/4.0", b"cuatro")]


def test_wal_corrupted_byte_truncates_from_that_record(tmp_path):
    path = tmp_path / "wal.log"
    _write_wal(path, RECORDS)
    r2_start = _end_of(RECORDS[:1])
    with open(path, "r+b") as f:
        f.seek(r2_start + len(_encode(*RECORDS[1])) - 1)  # último byte del payload de r2
        last = f.read(1)
        f.seek(-1, os.SEEK_CUR)
        f.write(bytes([last[0] ^ 0xFF]))

    assert WAL(str(path)).recover() == r2_start
    assert path.stat().st_size == r2_start
    assert _recover_and_replay(path) == RECORDS[:1]


def test_wal_corrupted_first_record(tmp_path):
    path = tmp_path / "wal.log"
    _write_wal(path, RECORDS)
    with open(path, "r+b") as f:
        f.seek(HEADER.size)  # primer byte del body de r1
        f.write(b"\xff")

    assert WAL(str(path)).recover() == 0
    assert path.stat().st_size == 0
    assert _recover_and_replay(path) == []


def test_wal_absurd_length_does_not_allocate(tmp_path):
    path = tmp_path / "wal.log"
    _write_wal(path, RECORDS)
    r3_start = _end_of(RECORDS[:2])
    with open(path, "r+b") as f:
        f.seek(r3_start)
        f.write(HEADER.pack(0xFFFFFFFF, 0))

    assert WAL(str(path)).recover() == r3_start
    assert path.stat().st_size == r3_start


@pytest.mark.parametrize("length", range(0, ID_LEN.size))
def test_wal_length_shorter_than_id_header_is_corrupt(tmp_path, length):
    """Un body de menos de ID_LEN.size bytes nunca es válido, aunque el CRC coincida."""
    path = tmp_path / "wal.log"
    _write_wal(path, RECORDS[:1])
    body = b"\x00" * length
    with open(path, "ab") as f:
        f.write(HEADER.pack(length, zlib.crc32(body)) + body)

    assert WAL(str(path)).recover() == _end_of(RECORDS[:1])
    assert path.stat().st_size == _end_of(RECORDS[:1])


# ---------------------------------------------------------------- replay


def test_wal_replay_is_lazy(tmp_path):
    """replay devuelve un iterador, no una lista armada en memoria."""
    path = tmp_path / "wal.log"
    _write_wal(path, RECORDS)
    gen = WAL(str(path)).replay()
    assert iter(gen) is gen
    assert not isinstance(gen, (list, tuple))
    assert next(gen) == RECORDS[0]
    gen.close()


def test_wal_replay_big_file_reads_first_record_without_consuming_all(tmp_path):
    path = tmp_path / "wal.log"
    records = [(f"gateway/{i}.0", b"x" * 100) for i in range(5000)]
    _write_wal(path, records)

    wal = WAL(str(path))
    wal.recover()
    gen = wal.replay()
    assert next(gen) == records[0]
    assert next(gen) == records[1]
    gen.close()


def test_wal_recover_truncates_even_if_replay_is_not_fully_consumed(tmp_path):
    """El truncado no depende de que alguien recorra replay() hasta el final."""
    path = tmp_path / "wal.log"
    good_end = _end_of(RECORDS[:2])
    _write_wal(path, RECORDS)
    with open(path, "r+b") as f:
        f.truncate(good_end + 3)

    wal = WAL(str(path))
    wal.recover()
    gen = wal.replay()
    assert next(gen) == RECORDS[0]
    gen.close()

    assert path.stat().st_size == good_end


def test_wal_replay_never_truncates(tmp_path):
    """Sin recover(), replay no toca el archivo aunque tenga basura al final."""
    path = tmp_path / "wal.log"
    _write_wal(path, RECORDS)
    with open(path, "ab") as f:
        f.write(b"basura")
    size = path.stat().st_size

    gen = WAL(str(path)).replay()
    assert next(gen) == RECORDS[0]
    gen.close()

    assert path.stat().st_size == size


def test_wal_replay_raises_on_corruption_if_not_recovered(tmp_path):
    path = tmp_path / "wal.log"
    _write_wal(path, RECORDS)
    with open(path, "ab") as f:
        f.write(b"basura")
    size = path.stat().st_size

    with pytest.raises(ValueError):
        list(WAL(str(path)).replay())
    assert path.stat().st_size == size


def test_wal_replay_from_offset(tmp_path):
    path = tmp_path / "wal.log"
    _write_wal(path, RECORDS)
    assert _recover_and_replay(path, start=_end_of(RECORDS[:1])) == RECORDS[1:]


def test_wal_replay_from_end_yields_nothing(tmp_path):
    path = tmp_path / "wal.log"
    _write_wal(path, RECORDS)
    assert _recover_and_replay(path, start=_end_of(RECORDS)) == []


def test_wal_replay_from_middle_of_record_does_not_destroy_data(tmp_path):
    """Un offset mal guardado no puede truncar registros válidos."""
    path = tmp_path / "wal.log"
    _write_wal(path, RECORDS)
    size = path.stat().st_size

    wal = WAL(str(path))
    wal.recover()
    try:
        list(wal.replay(start=_end_of(RECORDS[:1]) + 3))
    except ValueError:
        pass

    assert path.stat().st_size == size
    assert _recover_and_replay(path) == RECORDS


# ----------------------------------------------------------------- reset


def test_wal_reset(tmp_path):
    path = tmp_path / "wal.log"
    wal = WAL(str(path))
    wal.append(*RECORDS[0])
    wal.append(*RECORDS[1])
    wal.sync()
    wal.reset()
    assert path.stat().st_size == 0

    wal.append(*RECORDS[2])
    wal.sync()
    wal.close()
    assert _recover_and_replay(path) == RECORDS[2:]


def test_wal_reset_discards_unsynced_appends(tmp_path):
    path = tmp_path / "wal.log"
    wal = WAL(str(path))
    wal.append(*RECORDS[0])
    wal.reset()
    wal.close()
    assert _recover_and_replay(path) == []


def test_wal_reset_without_previous_append(tmp_path):
    path = tmp_path / "wal.log"
    wal = WAL(str(path))
    wal.reset()
    wal.close()
    assert _recover_and_replay(path) == []

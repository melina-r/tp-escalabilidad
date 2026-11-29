"""Tests de common/persistence."""
import os

import pytest

from common.persistence import WAL, atomic_write
from common.persistence.wal import HEADER, _encode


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



# ---------------------------------------------------------------- WAL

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


def test_wal_replay_missing_file(tmp_path):
    assert WAL(str(tmp_path / "wal.log")).replay() == []


def test_wal_roundtrip(tmp_path):
    path = tmp_path / "wal.log"
    _write_wal(path, RECORDS)
    assert WAL(str(path)).replay() == RECORDS


def test_wal_creates_missing_directory(tmp_path):
    path = tmp_path / "count_aggregation_0" / "client_1" / "wal.log"
    _write_wal(path, RECORDS[:1])
    assert WAL(str(path)).replay() == RECORDS[:1]


@pytest.mark.parametrize("payload", [b"a\nb", b"a\r\nb", b"\x00\xff", b""])
def test_wal_binary_safe_payloads(tmp_path, payload):
    path = tmp_path / "wal.log"
    _write_wal(path, [("id", payload)])
    assert WAL(str(path)).replay() == [("id", payload)]


def test_wal_non_ascii_id(tmp_path):
    path = tmp_path / "wal.log"
    _write_wal(path, [("gateway/ñandú.1", b"x")])
    assert WAL(str(path)).replay() == [("gateway/ñandú.1", b"x")]


def test_wal_append_without_sync_is_not_on_disk(tmp_path):
    path = tmp_path / "wal.log"
    wal = WAL(str(path))
    wal.append("id", b"x")
    assert path.stat().st_size == 0  # sigue en el buffer de Python
    wal.sync()
    assert path.stat().st_size == len(_encode("id", b"x"))
    wal.close()


def test_wal_truncated_at_every_byte_of_last_record(tmp_path):
    path = tmp_path / "wal.log"
    good_end = _end_of(RECORDS[:2])
    last_len = len(_encode(*RECORDS[2]))
    for cut in range(1, last_len):
        path.unlink(missing_ok=True)
        _write_wal(path, RECORDS)
        with open(path, "r+b") as f:
            f.truncate(good_end + cut)

        assert WAL(str(path)).replay() == RECORDS[:2], f"corte en +{cut}"
        assert path.stat().st_size == good_end, f"corte en +{cut}"


def test_wal_append_after_truncation_has_no_garbage_in_between(tmp_path):
    path = tmp_path / "wal.log"
    _write_wal(path, RECORDS)
    with open(path, "r+b") as f:
        f.truncate(_end_of(RECORDS[:2]) + 5)

    wal = WAL(str(path))
    wal.replay()
    wal.append("gateway/4.0", b"cuatro")
    wal.sync()
    wal.close()

    assert WAL(str(path)).replay() == RECORDS[:2] + [("gateway/4.0", b"cuatro")]


def test_wal_corrupted_byte_truncates_from_that_record(tmp_path):
    path = tmp_path / "wal.log"
    _write_wal(path, RECORDS)
    r2_start = _end_of(RECORDS[:1])
    with open(path, "r+b") as f:
        f.seek(r2_start + len(_encode(*RECORDS[1])) - 1)  # último byte del payload de r2
        last = f.read(1)
        f.seek(-1, os.SEEK_CUR)
        f.write(bytes([last[0] ^ 0xFF]))

    assert WAL(str(path)).replay() == RECORDS[:1]
    assert path.stat().st_size == r2_start


def test_wal_corrupted_first_record(tmp_path):
    path = tmp_path / "wal.log"
    _write_wal(path, RECORDS)
    with open(path, "r+b") as f:
        f.seek(HEADER.size)  # primer byte del body de r1
        f.write(b"\xff")

    assert WAL(str(path)).replay() == []
    assert path.stat().st_size == 0


def test_wal_absurd_length_does_not_allocate(tmp_path):
    path = tmp_path / "wal.log"
    _write_wal(path, RECORDS)
    r3_start = _end_of(RECORDS[:2])
    with open(path, "r+b") as f:
        f.seek(r3_start)
        f.write(HEADER.pack(0xFFFFFFFF, 0))

    assert WAL(str(path)).replay() == RECORDS[:2]
    assert path.stat().st_size == r3_start


def test_wal_replay_from_offset(tmp_path):
    path = tmp_path / "wal.log"
    _write_wal(path, RECORDS)
    assert WAL(str(path)).replay(start=_end_of(RECORDS[:1])) == RECORDS[1:]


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
    assert WAL(str(path)).replay() == RECORDS[2:]


def test_wal_reset_discards_unsynced_appends(tmp_path):
    path = tmp_path / "wal.log"
    wal = WAL(str(path))
    wal.append(*RECORDS[0])
    wal.reset()
    wal.close()
    assert WAL(str(path)).replay() == []


def test_wal_reset_without_previous_append(tmp_path):
    path = tmp_path / "wal.log"
    wal = WAL(str(path))
    wal.reset()
    wal.close()
    assert WAL(str(path)).replay() == []

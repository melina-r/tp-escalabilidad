"""Tests de common/persistence."""
import os
import zlib

import pytest

from common.persistence import WAL, atomic_write
from common.persistence import atomic as atomic_module
from common.persistence.wal import HEADER, ID_LEN, CorruptRecordError, encode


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
    return sum(len(encode(b, p)) for b, p in records)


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
    last_len = len(encode(*RECORDS[2]))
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
        f.seek(r2_start + len(encode(*RECORDS[1])) - 1)  # último byte del payload de r2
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


def test_wal_append_write_error_truncates_and_reports_it(tmp_path, monkeypatch):
    """Un write fallido deja el WAL en el último registro válido y lo informa."""
    path = tmp_path / "wal.log"
    _write_wal(path, RECORDS[:1])

    class FailingFile:
        def write(self, data):
            with open(path, "ab") as f:  # registro a medias antes de fallar
                f.write(data[:3])
            raise OSError("disco lleno")

        def close(self):
            pass

    monkeypatch.setattr(WAL, "_open", lambda self: setattr(self, "_file", FailingFile()))
    with pytest.raises(OSError, match="file truncated") as exc:
        WAL(str(path)).append(*RECORDS[1])
    assert isinstance(exc.value.__cause__, OSError)
    assert path.stat().st_size == _end_of(RECORDS[:1])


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


# ------------------------------------------------------------ StateStore
#
# Estado de prueba: lista de payloads aplicados, en orden. Así se ve tanto
# qué se aplicó como si algo se aplicó dos veces.

from common.persistence import StateStore
from common.persistence.state_store import SNAPSHOT_FILE, SNAPSHOT_HEADER, WAL_FILE
from common.persistence.wal import decode_body


class ListState:
    """PersistentState mínimo: [len u32][str utf-8] por item."""

    def __init__(self, items=None):
        self.items = list(items or [])

    def apply(self, payload):
        self.items.append(payload.decode())

    def to_bytes(self):
        out = b""
        for item in self.items:
            b = item.encode()
            out += ID_LEN.pack(len(b)) + b
        return out

    @staticmethod
    def from_bytes(data):
        items, pos = [], 0
        while pos < len(data):
            (n,) = ID_LEN.unpack_from(data, pos)
            pos += ID_LEN.size
            items.append(data[pos:pos + n].decode())
            pos += n
        return ListState(items)


def _recover(dir_path, keep_log=False):
    store = StateStore(str(dir_path), keep_log=keep_log)
    return store, store.recover(ListState()).items


@pytest.mark.parametrize("items", [[], ["uno"], ["uno", "", "ñandú"]])
def test_list_state_roundtrip(items):
    assert ListState.from_bytes(ListState(items).to_bytes()).items == items


def test_store_empty_directory(tmp_path):
    _, state = _recover(tmp_path / "client_1")
    assert state == []


def test_store_wal_without_snapshot(tmp_path):
    store, _ = _recover(tmp_path)
    store.log("b1", b"uno")
    store.log("b2", b"dos")
    store.close()

    store, state = _recover(tmp_path)
    assert state == ["uno", "dos"]
    assert store.is_processed("b1") and store.is_processed("b2")
    assert not (tmp_path / SNAPSHOT_FILE).exists()


def test_store_snapshot_without_wal(tmp_path):
    store, _ = _recover(tmp_path)
    store.log("b1", b"uno")
    store.checkpoint(ListState(["uno"]))
    store.close()
    (tmp_path / WAL_FILE).unlink()

    store, state = _recover(tmp_path)
    assert state == ["uno"]
    assert store.is_processed("b1")


def test_store_snapshot_plus_later_wal(tmp_path):
    store, _ = _recover(tmp_path)
    store.log("b1", b"uno")
    store.checkpoint(ListState(["uno"]))
    store.log("b2", b"dos")
    store.close()

    _, state = _recover(tmp_path)
    assert state == ["uno", "dos"]


def test_store_crash_between_snapshot_and_reset(tmp_path, monkeypatch):
    """Registros en el WAL y en el snapshot a la vez no se aplican dos veces."""
    store = StateStore(str(tmp_path))
    state = store.recover(ListState())
    for batch_id, payload in [("b1", b"uno"), ("b2", b"dos")]:
        store.log(batch_id, payload)
        state.apply(payload)

    def crash():
        raise OSError("caida")

    monkeypatch.setattr(store._wal, "reset", crash)
    with pytest.raises(OSError):
        store.checkpoint(state)
    store.close()
    assert (tmp_path / WAL_FILE).stat().st_size > 0

    _, state = _recover(tmp_path)
    assert state == ["uno", "dos"]


def test_store_duplicate_ids_in_wal_applied_once(tmp_path):
    wal = WAL(str(tmp_path / WAL_FILE))
    wal.append("b1", b"uno")
    wal.append("b1", b"uno")
    wal.append("b2", b"dos")
    wal.sync()
    wal.close()

    _, state = _recover(tmp_path)
    assert state == ["uno", "dos"]


def test_store_wal_cut_mid_record(tmp_path):
    store, _ = _recover(tmp_path)
    store.log("b1", b"uno")
    store.log("b2", b"dos")
    store.close()
    wal_path = tmp_path / WAL_FILE
    with open(wal_path, "r+b") as f:
        f.truncate(wal_path.stat().st_size - 2)

    store, state = _recover(tmp_path)
    assert state == ["uno"]
    assert not store.is_processed("b2")


def test_store_leftover_snapshot_tmp(tmp_path):
    store, _ = _recover(tmp_path)
    store.log("b1", b"uno")
    store.checkpoint(ListState(["uno"]))
    store.close()
    (tmp_path / (SNAPSHOT_FILE + ".tmp")).write_bytes(b"snapshot a medio escribir")

    store = StateStore(str(tmp_path))
    state = store.recover(ListState())
    assert state.items == ["uno"]
    store.log("b2", b"dos")
    state.apply(b"dos")
    store.checkpoint(state)
    store.close()
    assert not (tmp_path / (SNAPSHOT_FILE + ".tmp")).exists()
    assert _recover(tmp_path)[1] == ["uno", "dos"]


# ------------------------------------------------- StateStore keep_log=True


def test_store_keep_log_checkpoint_does_not_truncate(tmp_path):
    store, _ = _recover(tmp_path, keep_log=True)
    store.log("b1", b"uno")
    size = (tmp_path / WAL_FILE).stat().st_size
    store.checkpoint(ListState(["uno"]))
    store.close()
    assert (tmp_path / WAL_FILE).stat().st_size == size


def test_store_keep_log_replays_only_after_offset(tmp_path, monkeypatch):
    store, _ = _recover(tmp_path, keep_log=True)
    store.log("b1", b"uno")
    store.checkpoint(ListState(["uno"]))
    store.log("b2", b"dos")
    store.close()

    calls = []
    original_apply = ListState.apply

    def counting_apply(self, payload):
        calls.append(payload)
        original_apply(self, payload)

    monkeypatch.setattr(ListState, "apply", counting_apply)
    store, state = _recover(tmp_path, keep_log=True)
    assert calls == [b"dos"]
    assert state == ["uno", "dos"]
    assert store.is_processed("b1") and store.is_processed("b2")


def test_store_keep_log_crash_before_checkpoint(tmp_path):
    store, _ = _recover(tmp_path, keep_log=True)
    store.log("b1", b"uno")
    store.log("b2", b"dos")
    store.close()

    _, state = _recover(tmp_path, keep_log=True)
    assert state == ["uno", "dos"]


def test_store_iter_log_includes_checkpointed_records(tmp_path):
    store, _ = _recover(tmp_path, keep_log=True)
    store.log("b1", b"uno")
    store.checkpoint(ListState(["uno"]))
    store.log("b2", b"dos")
    store.close()

    store, _ = _recover(tmp_path, keep_log=True)
    log = store.iter_log()
    assert iter(log) is log
    assert list(log) == [("b1", b"uno"), ("b2", b"dos")]


# ------------------------------------------------------- formato snapshot


def _snapshot_with_one_checkpoint(dir_path):
    store, _ = _recover(dir_path)
    store.log("b1", b"uno")
    store.checkpoint(ListState(["uno"]))
    store.close()
    return dir_path / SNAPSHOT_FILE


def _write_raw_snapshot(dir_path, body):
    """Snapshot con CRC válido y body arbitrario, para probar el parser."""
    (dir_path / SNAPSHOT_FILE).write_bytes(encode("snapshot", body))


def test_store_snapshot_binary_layout(tmp_path):
    """Especificación del formato: [offset u64][n_ids u32]([len u32][id])*[estado]."""
    raw = _snapshot_with_one_checkpoint(tmp_path).read_bytes()
    _, body = decode_body(raw[HEADER.size:])
    expected = (
        SNAPSHOT_HEADER.pack(0, 1)
        + ID_LEN.pack(2) + b"b1"
        + ListState(["uno"]).to_bytes()
    )
    assert body == expected


def test_store_snapshot_ids_are_sorted(tmp_path):
    store, _ = _recover(tmp_path)
    for batch_id in ["b3", "b1", "b2"]:
        store.log(batch_id, b"x")
    store.checkpoint(ListState())
    store.close()
    _, body = decode_body((tmp_path / SNAPSHOT_FILE).read_bytes()[HEADER.size:])
    assert body.index(b"b1") < body.index(b"b2") < body.index(b"b3")


def test_store_big_offset_roundtrip(tmp_path):
    """El offset es u64: no se corta en 2^32."""
    big = 2**40
    _write_raw_snapshot(tmp_path, SNAPSHOT_HEADER.pack(big, 0))
    offset, ids, state = StateStore(str(tmp_path))._load_snapshot()
    assert (offset, ids, state) == (big, set(), b"")


@pytest.mark.parametrize("cut", [1, HEADER.size, HEADER.size + 3])
def test_store_truncated_snapshot_raises(tmp_path, cut):
    path = _snapshot_with_one_checkpoint(tmp_path)
    data = path.read_bytes()
    path.write_bytes(data[: len(data) - cut])
    with pytest.raises(CorruptRecordError):
        _recover(tmp_path)


def test_store_corrupted_byte_in_snapshot_raises(tmp_path):
    path = _snapshot_with_one_checkpoint(tmp_path)
    data = bytearray(path.read_bytes())
    data[-1] ^= 0xFF
    path.write_bytes(bytes(data))
    with pytest.raises(CorruptRecordError):
        _recover(tmp_path)


def test_store_trailing_garbage_in_snapshot_raises(tmp_path):
    path = _snapshot_with_one_checkpoint(tmp_path)
    path.write_bytes(path.read_bytes() + b"x")
    with pytest.raises(CorruptRecordError):
        _recover(tmp_path)


def test_store_empty_snapshot_raises(tmp_path):
    (tmp_path / SNAPSHOT_FILE).write_bytes(b"")
    with pytest.raises(CorruptRecordError):
        _recover(tmp_path)


@pytest.mark.parametrize("body", [
    b"\x00" * (SNAPSHOT_HEADER.size - 1),                    # header incompleto
    SNAPSHOT_HEADER.pack(0, 1),                              # falta el id anunciado
    SNAPSHOT_HEADER.pack(0, 1) + ID_LEN.pack(2)[:2],         # header de id incompleto
    SNAPSHOT_HEADER.pack(0, 1) + ID_LEN.pack(99) + b"b1",    # id_len pasa el buffer
])
def test_store_malformed_snapshot_with_valid_crc_raises(tmp_path, body):
    """El CRC no detecta un body mal armado: lo detecta el chequeo de largos."""
    _write_raw_snapshot(tmp_path, body)
    with pytest.raises(CorruptRecordError):
        _recover(tmp_path)

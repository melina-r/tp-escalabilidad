# tests/test_join.py
import pytest

from common.protocol.partial_results import (
    BatchResult,
    EofResult,
    SharedWord,
    Top20,
    WordCount,
)
from tests.utils.fakes import FakeAckHandler, FakeQueue
from workers.join.src.main import Join

JMAIN = "workers.join.src.main"


@pytest.fixture(autouse=True)
def _two_upstreams(monkeypatch):
    monkeypatch.setattr(f"{JMAIN}.UPSTREAM_AMOUNT", 2)


def _new(state_dir):
    return Join(input_queue=FakeQueue(), output_queue=FakeQueue(), state_dir=str(state_dir))


def _run(state_dir, messages):
    worker = _new(state_dir)
    for body in messages:
        handler = FakeAckHandler()
        worker.process_message(body, handler.ack, handler.nack)
    return worker


def _crash(worker):
    for store, _ in worker.clients.values():
        store.close()


def _wc(word, count, en, fr, client="client_1"):
    return WordCount(client, word, count, {"en": en, "fr": fr})


def _batch(batch_id, *items, client="client_1"):
    return BatchResult(client, list(items), batch_id).to_tlv()


def _eof(emitter_id, client="client_1"):
    return EofResult(client, emitter_id=emitter_id).to_tlv()


def flat_objects(queue):
    return [
        item
        for m in queue.sent_objects
        for item in (m.results if isinstance(m, BatchResult) else [m])
    ]


def test_join_accumulates_without_emitting_before_eof(tmp_path):
    worker = _run(tmp_path, [_batch("b/0", _wc("hotel", 15, 10, 5)), _eof(0)])
    assert worker.output_queue.sent_objects == []
    _crash(worker)


def test_join_q3_shared_words_filter_on_eof(tmp_path):
    worker = _run(tmp_path, [
        _batch("b/0", _wc("hotel", 15, 10, 5), _wc("apple", 10, 10, 0), _wc("croissant", 5, 0, 5)),
        _eof(0), _eof(1),
    ])
    shared = [o for o in flat_objects(worker.output_queue) if isinstance(o, SharedWord)]
    assert [(s.client, s.word) for s in shared] == [("client_1", "hotel")]


def test_join_q4_top_20_words_ordering_and_limit(tmp_path):
    items = [_wc(f"word_{i}", i, i, 0) for i in range(1, 26)]
    worker = _run(tmp_path, [_batch("b/0", *items), _eof(0), _eof(1)])
    top = [o for o in flat_objects(worker.output_queue) if isinstance(o, Top20)]
    assert [t.word for t in top] == [f"word_{i}" for i in range(25, 5, -1)]
    assert [t.count for t in top] == list(range(25, 5, -1))


def test_join_emits_eof_after_results(tmp_path):
    worker = _run(tmp_path, [_batch("b/0", _wc("test", 5, 3, 2)), _eof(0), _eof(1)])
    last = worker.output_queue.sent_objects[-1]
    assert isinstance(last, EofResult) and last.client == "client_1"


def test_client_without_words_emits_only_eof(tmp_path):
    worker = _run(tmp_path, [_eof(0), _eof(1)])
    assert [type(o) for o in worker.output_queue.sent_objects] == [EofResult]
    assert worker.finished == {"client_1"}


def test_eof_is_acked_only_after_emitting(tmp_path):
    worker = _new(tmp_path)
    seen = []
    worker.process_message(_eof(0), lambda: None, lambda: None)
    worker.process_message(_eof(1), lambda: seen.append(len(worker.output_queue.sent_objects)), lambda: None)
    assert seen == [1]  # al ackear, el EOF de salida ya se mandó


def test_duplicates_are_applied_once(tmp_path):
    msg = _batch("b/0", _wc("a", 2, 1, 1))
    worker = _run(tmp_path, [msg, msg, _eof(0), _eof(0)])
    _, state = worker.clients["client_1"]
    assert state.words == {"a": [2, 1, 1]}
    assert not state.is_complete(2)
    _crash(worker)


def test_late_messages_after_finish_are_discarded(tmp_path):
    msg = _batch("b/0", _wc("a", 2, 1, 1))
    worker = _run(tmp_path, [msg, _eof(0), _eof(1)])
    sent = len(worker.output_queue.sent_bytes)
    for body in (msg, _eof(1)):
        worker.process_message(body, lambda: None, lambda: None)
    assert len(worker.output_queue.sent_bytes) == sent


def test_shared_words_are_sorted(tmp_path):
    a = _run(tmp_path / "a", [_batch("b/0", _wc("zeta", 1, 1, 1), _wc("alfa", 1, 1, 1)), _eof(0), _eof(1)])
    b = _run(tmp_path / "b", [_batch("b/0", _wc("alfa", 1, 1, 1), _wc("zeta", 1, 1, 1)), _eof(0), _eof(1)])
    words = [o.word for o in flat_objects(a.output_queue) if isinstance(o, SharedWord)]
    assert words == ["alfa", "zeta"]
    assert a.output_queue.sent_bytes == b.output_queue.sent_bytes


MESSAGES = [
    _batch("b/0", _wc("b", 2, 2, 0), _wc("a", 1, 0, 1)),
    _batch("b/1", _wc("b", 1, 0, 1)),
    _eof(0),
    _batch("b/2", _wc("c", 5, 5, 0)),
    _eof(1),
]


def test_kill_mid_client_matches_uninterrupted_run(tmp_path, monkeypatch):
    monkeypatch.setattr(f"{JMAIN}.CHECKPOINT_INTERVAL", 2)  # recovery con snapshot + WAL
    expected = _run(tmp_path / "a", MESSAGES).output_queue.sent_bytes
    assert expected

    first = _run(tmp_path / "b", MESSAGES[:3])
    assert first.output_queue.sent_bytes == []
    _crash(first)
    second = _run(tmp_path / "b", MESSAGES[2:])  # el último mensaje vuelve duplicado
    assert second.output_queue.sent_bytes == expected
    assert second.finished == {"client_1"}


def test_kill_after_emit_before_finished_reemits_same_messages(tmp_path):
    expected = _run(tmp_path / "a", MESSAGES).output_queue.sent_bytes
    # Se cae después de loguear el último EOF y antes de escribir finished.bin.
    first = _run(tmp_path / "b", MESSAGES[:4])
    store, state = first._client("client_1")
    state.apply(MESSAGES[4])
    store.log("eof/1", MESSAGES[4])
    _crash(first)
    second = _new(tmp_path / "b")  # el recovery termina el cliente
    assert second.output_queue.sent_bytes == expected
    assert second.finished == {"client_1"}


def test_restart_after_finished_reemits_identically(tmp_path):
    # El estado se purga al terminar: todo redelivered reprocesa y re-emite
    # los mismos mensajes (los deduplica el downstream).
    first = _run(tmp_path, MESSAGES)
    expected = list(first.output_queue.sent_bytes)
    _crash(first)
    second = _run(tmp_path, MESSAGES)
    assert second.output_queue.sent_bytes == expected
    assert second.finished == {"client_1"}

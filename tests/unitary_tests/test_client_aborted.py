"""Limpieza de un cliente abortado en cada etapa del pipeline."""
import os

import pytest

from common.persistence.stateful_node import FINISHED_FILE
from common.protocol.partial_results import (
    Article,
    ArticleWordCount,
    BatchResult,
    CleanedWords,
    ClientAborted,
    EofResult,
    WordCount,
    from_bytes,
)
from common.utils.eof_token import EofTokenBarrier
from tests.utils.fakes import FakeAckHandler, FakeQueue
from workers.article_word_counter.src import main as awc_main
from workers.count_aggregation.src.main import CountAggregation
from workers.join.src.main import Join
from workers.mean_aggregation.src.main import MeanAggregation
from workers.word_cleaner.src import main as cleaner_main
from workers.word_counter.src import main as wc_main
from workers.year_filter.src import main as year_main

ABORT = ClientAborted("c1").to_tlv()


def _article(client):
    return Article(client, "u", "2019-01-01", "2019-01-01", "en", "n", "hotel palace")


def _cleaned(client):
    return CleanedWords(client, "en", "u", 2019, ["hotel", "palace"])


def test_abort_seen_roundtrips():
    assert from_bytes(ABORT).seen == set()
    assert from_bytes(ClientAborted("c1", [2, 0]).to_tlv()).seen == {0, 2}


# ------------------------------------------- barrera

def test_every_replica_sees_the_abort_and_only_the_last_forwards():
    queue, forwarded = FakeQueue(), []
    token = from_bytes(ABORT)
    for replica in range(3):
        barrier = EofTokenBarrier(replica, 3, 1, queue)
        barrier.on_abort(token, forwarded.append)
        assert barrier.is_aborted("c1")
        assert forwarded == ([] if replica < 2 else ["c1"])
        if replica < 2:
            token = queue.sent_objects[replica]
    assert [t.seen for t in queue.sent_objects] == [{0}, {0, 1}]


def test_barrier_forgets_the_client_and_drops_its_eof_after_a_restart(tmp_path):
    queue, finished = FakeQueue(), []

    def barrier():
        return EofTokenBarrier(0, 2, 2, queue, state_dir=str(tmp_path))

    barrier().on_token(EofResult("c1", emitter_id=0), finished.append)
    barrier().on_token(EofResult("c2", emitter_id=0), finished.append)
    barrier().on_abort(from_bytes(ABORT), finished.append)
    sent = len(queue.sent_bytes)

    restarted = barrier()
    restarted.on_token(EofResult("c1", emitter_id=1), finished.append)
    assert finished == [] and len(queue.sent_bytes) == sent
    assert "c1" not in restarted._pending
    restarted.on_token(EofResult("c2", emitter_id=1), finished.append)
    assert finished == ["c2"]  # el otro cliente sigue


# ------------------------------------------- workers con cola compartida

def _year_filter():
    out, nxt = FakeQueue(), FakeQueue()
    return year_main.YearFilter(FakeQueue(), out, nxt), [nxt], [out], _article


def _word_cleaner():
    outs = [FakeQueue(), FakeQueue()]
    return cleaner_main.WordCleaner(FakeQueue(), *outs), outs, [], _article


def _word_counter():
    worker = wc_main.WordCounter(output_queue=FakeQueue(), input_queue=FakeQueue())
    worker.data_output_exchange = outs = [FakeQueue(), FakeQueue()]
    return worker, outs, [], _cleaned


def _article_word_counter():
    worker = awc_main.ArticleWordCounter(output_queue=FakeQueue(), input_queue=FakeQueue())
    outs = [FakeQueue() for _ in range(awc_main.AGGREGATION_AMOUNT)]
    worker.data_output_exchange = outs
    target = outs[awc_main.crc32(b"c1") % len(outs)]
    return worker, [target], [q for q in outs if q is not target], _cleaned


STAGES = [_year_filter, _word_cleaner, _word_counter, _article_word_counter]


def _process(worker, body):
    handler = FakeAckHandler()
    method = getattr(worker, "process_data_message", None) or worker.process_message
    method(body, handler.ack, handler.nack)
    assert handler.acked and not handler.nacked


@pytest.mark.parametrize("build", STAGES)
def test_stage_cleans_forwards_and_discards_late_messages(build, monkeypatch):
    worker, next_queues, other_queues, item = build()
    worker.eof_barrier = EofTokenBarrier(0, 1, 1, worker.input_queue)
    _process(worker, BatchResult("c1", [item("c1")], "gateway/0").to_tlv())
    _process(worker, BatchResult("c2", [item("c2")], "gateway/0").to_tlv())
    assert "c1" in worker._emitted

    _process(worker, ABORT)
    assert set(worker._emitted) == {"c2"}
    for queue in next_queues:  # detrás de los datos, y con seen vacío
        last = queue.sent_objects[-1]
        assert isinstance(last, ClientAborted) and (last.client, last.seen) == ("c1", set())
    assert not any(isinstance(m, ClientAborted) for q in other_queues for m in q.sent_objects)

    before = [len(q.sent_bytes) for q in next_queues + other_queues]
    _process(worker, BatchResult("c1", [item("c1")], "gateway/1").to_tlv())
    _process(worker, EofResult("c1", emitter_id=0).to_tlv())
    assert [len(q.sent_bytes) for q in next_queues + other_queues] == before
    assert set(worker._emitted) == {"c2"}
    _process(worker, BatchResult("c2", [item("c2")], "gateway/1").to_tlv())
    assert sum(len(q.sent_bytes) for q in next_queues) > sum(before[:len(next_queues)])


# ------------------------------------------- nodos stateful

STATEFUL = [
    (CountAggregation, lambda c: WordCount(c, "hotel", 1, {"en": 1})),
    (MeanAggregation, lambda c: ArticleWordCount(c, "u", 3, 2019)),
    (Join, lambda c: WordCount(c, "hotel", 1, {"en": 1})),
]


def _node(cls, tmp_path):
    return cls(FakeQueue(), FakeQueue(), state_dir=str(tmp_path))


def _output(node):
    return getattr(node, "output_exchange", None) or node.output_queue


def _close(node):
    for store, _ in node.clients.values():
        store.close()


@pytest.mark.parametrize("cls,item", STATEFUL)
def test_node_cleans_without_emitting(cls, item, tmp_path, monkeypatch):
    monkeypatch.setattr(f"{cls.__module__}.UPSTREAM_AMOUNT", 2)
    node = _node(cls, tmp_path)
    for client in ("c1", "c2"):
        _process(node, BatchResult(client, [item(client)], "b/0", emitter_id=0).to_tlv())
        _process(node, EofResult(client, emitter_id=0).to_tlv())

    _process(node, ABORT)
    _process(node, ABORT)
    sent = _output(node).sent_objects
    assert all(isinstance(m, ClientAborted) for m in sent)
    assert len(sent) == (2 if cls is CountAggregation else 0)
    assert os.listdir(tmp_path / "c1") == [FINISHED_FILE]
    assert set(node.clients) == {"c2"} and "c1" not in node.pending

    _close(node)
    node = _node(cls, tmp_path)  # tras reiniciar sigue descartando lo tardío
    _process(node, BatchResult("c1", [item("c1")], "b/1", emitter_id=1).to_tlv())
    _process(node, EofResult("c1", emitter_id=1).to_tlv())
    assert set(node.clients) == {"c2"} and _output(node).sent_bytes == []
    _process(node, EofResult("c2", emitter_id=1).to_tlv())  # el otro termina normal
    assert any(isinstance(m, EofResult) for m in _output(node).sent_objects)


@pytest.mark.parametrize("cls,item", STATEFUL)
def test_abort_of_unknown_client_leaves_a_tombstone(cls, item, tmp_path):
    node = _node(cls, tmp_path)
    _process(node, ABORT)
    _process(node, BatchResult("c1", [item("c1")], "b/0", emitter_id=0).to_tlv())
    assert node.clients == {} and os.listdir(tmp_path / "c1") == [FINISHED_FILE]


def test_finished_count_aggregation_still_forwards_to_its_join(tmp_path):
    node = _node(CountAggregation, tmp_path)
    node.finished.add("c1")
    _process(node, ABORT)
    assert [m.client for m in node.output_exchange.sent_objects] == ["c1"]
    assert node.output_exchange.routing_keys[0].startswith("join_")


def test_crash_between_forward_and_tombstone_forwards_again(tmp_path, monkeypatch):
    node = _node(CountAggregation, tmp_path)
    _process(node, BatchResult("c1", [WordCount("c1", "h", 1, {"en": 1})], "b/0", emitter_id=0).to_tlv())

    def crash(client_id):
        raise OSError("muere")

    monkeypatch.setattr(node, "_close_client", crash)
    handler = FakeAckHandler()
    with pytest.raises(OSError):
        node.process_message(ABORT, handler.ack, handler.nack)
    assert not handler.acked
    _close(node)

    node = _node(CountAggregation, tmp_path)
    _process(node, ABORT)
    assert len(node.output_exchange.sent_bytes) == 1
    assert os.listdir(tmp_path / "c1") == [FINISHED_FILE]

"""

Mean Aggregation Tests
Este worker recibe los ArticleWordCount y los suma según el artículo.
Cuando recibe los EOF esperados y todos los batches que prometen, calcula el promedio de los articulos anteriores a 2020 y para cada articulo con año mayor a 2020, si supera el promedio emite un struct LongArticle con url y fecha de modificación.

Funcionamiento esperado:
- Recibe structs de tipo ArticleWordCount y EofResult.
- Para cada ArticleWordCount, acumula la cantidad de palabras por artículo.
- Si recibe un articulo con año menor o igual a 2020 actualiza los contadores de cantidad de palabras y cantidad de articulos.
- Si recibe un articulo con año mayor a 2020, lo almacena para su posterior evaluación.
- Al recibir un EofResult, verifica si ya recibió los EOF esperados y todos los batches que prometen. Si es así, calcula el promedio de palabras por artículo para los artículos hasta 2020 y emite un struct LongArticle por cada artículo con año mayor a 2020 que supere el promedio.

"""
import pytest

from common.protocol.partial_results import (
    ArticleWordCount,
    BatchResult,
    EofResult,
    LongArticle,
)
from tests.utils.fakes import FakeAckHandler, FakeQueue
from workers.mean_aggregation.src.main import MeanAggregation


@pytest.fixture
def mean_aggregation_setup(monkeypatch, tmp_path):
    """Fixture que crea las colas fake y la instancia de MeanAggregation."""
    monkeypatch.setattr("workers.mean_aggregation.src.main.UPSTREAM_AMOUNT", 2)
    word_counter_queue = FakeQueue()
    article_word_counter_queue = FakeQueue()
    ack_handler = FakeAckHandler()

    worker = MeanAggregation(
        input_exchange=FakeQueue(),
        output_queue=FakeQueue(),
        state_dir=str(tmp_path),
    )
    return worker, word_counter_queue, article_word_counter_queue, ack_handler


def flat_objects(queue):
    """Aplana los items de los BatchResult emitidos."""
    return [
        item
        for m in queue.sent_objects
        for item in (m.results if isinstance(m, BatchResult) else [m])
    ]

def test_mean_aggregation_accumulates_counts(mean_aggregation_setup):
    """Test that the MeanAggregation correctly accumulates counts and emits LongArticle messages."""
    worker, _, _, ack_handler = mean_aggregation_setup

    # Simulate receiving ArticleWordCount messages from both queues
    article_word_count_1 = ArticleWordCount(
        client="client_1", url="https://example.com/article1", word_count=100, year=2019
    )
    article_word_count_2 = ArticleWordCount(
        client="client_1", url="https://example.com/article2", word_count=200, year=2020
    )
    article_word_count_3 = ArticleWordCount(
        client="client_1", url="https://example.com/article3", word_count=300, year=2021
    )

    # Process ArticleWordCount messages
    worker.process_message(
        body=BatchResult(
            "client_1", [article_word_count_1, article_word_count_2], "test/0"
        ).to_tlv(),
        ack=ack_handler.ack,
        nack=ack_handler.nack,
    )
    worker.process_message(
        body=BatchResult("client_1", [article_word_count_3], "test/1").to_tlv(),
        ack=ack_handler.ack,
        nack=ack_handler.nack,
    )

    # Simulate receiving one EofResult from each upstream
    worker.process_message(
        body=EofResult(client="client_1", emitter_id=0).to_tlv(),
        ack=ack_handler.ack,
        nack=ack_handler.nack,
    )

    worker.process_message(
        body=EofResult(client="client_1", emitter_id=1).to_tlv(),
        ack=ack_handler.ack,
        nack=ack_handler.nack,
    )

    # Check that the output queue has the expected LongArticle messages
    long_articles = [m for m in flat_objects(worker.output_queue) if isinstance(m, LongArticle)]
    assert len(long_articles) == 1
    assert long_articles[0].url == "https://example.com/article3"

def test_mean_aggregation_no_long_articles(mean_aggregation_setup):
    """Test that the MeanAggregation does not emit LongArticle messages if no articles exceed the average."""
    worker, _, _, ack_handler = mean_aggregation_setup

    # Simulate receiving ArticleWordCount messages from both queues
    article_word_count_1 = ArticleWordCount(
        client="client_1", url="https://example.com/article1", word_count=100, year=2019
    )
    article_word_count_2 = ArticleWordCount(
        client="client_1", url="https://example.com/article2", word_count=200, year=2020
    )
    article_word_count_3 = ArticleWordCount(
        client="client_1", url="https://example.com/article3", word_count=150, year=2021
    )

    # Process ArticleWordCount messages
    worker.process_message(
        body=BatchResult(
            "client_1",
            [article_word_count_1, article_word_count_2, article_word_count_3],
            "test/0",
        ).to_tlv(),
        ack=ack_handler.ack,
        nack=ack_handler.nack,
    )

    # Simulate receiving one EofResult from each upstream
    worker.process_message(
        body=EofResult(client="client_1", emitter_id=0).to_tlv(),
        ack=ack_handler.ack,
        nack=ack_handler.nack,
    )

    worker.process_message(
        body=EofResult(client="client_1", emitter_id=1).to_tlv(),
        ack=ack_handler.ack,
        nack=ack_handler.nack,
    )

    # Check that the output queue has no LongArticle messages
    long_articles = [m for m in flat_objects(worker.output_queue) if isinstance(m, LongArticle)]
    assert len(long_articles) == 0

def test_mean_aggregation_without_articles_before_2020(mean_aggregation_setup):
    """Test that the MeanAggregation handles the case where there are no articles before 2020."""
    worker, _, _, ack_handler = mean_aggregation_setup

    # Simulate receiving ArticleWordCount messages from both queues
    article_word_count_1 = ArticleWordCount(
        client="client_1", url="https://example.com/article1", word_count=300, year=2021
    )
    article_word_count_2 = ArticleWordCount(
        client="client_1", url="https://example.com/article2", word_count=400, year=2022
    )

    # Process ArticleWordCount messages
    worker.process_message(
        body=BatchResult(
            "client_1", [article_word_count_1, article_word_count_2], "test/0"
        ).to_tlv(),
        ack=ack_handler.ack,
        nack=ack_handler.nack,
    )

    # Simulate receiving one EofResult from each upstream
    worker.process_message(
        body=EofResult(client="client_1", emitter_id=0).to_tlv(),
        ack=ack_handler.ack,
        nack=ack_handler.nack,
    )

    worker.process_message(
        body=EofResult(client="client_1", emitter_id=1).to_tlv(),
        ack=ack_handler.ack,
        nack=ack_handler.nack,
    )

    # Check that the output queue has no LongArticle messages since there are no articles before 2020
    long_articles = [m for m in flat_objects(worker.output_queue) if isinstance(m, LongArticle)]
    assert len(long_articles) == 0


# ------------------------------------------------------------- MeanState

from common.persistence.wal import CorruptRecordError
from common.persistence.stateful_node import eof_record_id
from workers.mean_aggregation.src.main import MeanState


def _state_tuple(state):
    return state.sum, state.n, state.eof_emitters


@pytest.mark.parametrize("state", [
    MeanState(),
    MeanState(300, 2, [1, 0]),
    MeanState(2**40, 7, [3]),  # sum > 2^32: por eso es u64
])
def test_mean_state_roundtrip(state):
    assert _state_tuple(MeanState.from_bytes(state.to_bytes())) == _state_tuple(state)


def test_mean_state_applies_only_up_to_2020():
    state = MeanState()
    state.apply(BatchResult("client_1", [
        ArticleWordCount("client_1", "a1", 100, 2019),
        ArticleWordCount("client_1", "a2", 200, 2020),
        ArticleWordCount("client_1", "a3", 999, 2021),
    ], "b/0").to_tlv())
    assert (state.sum, state.n) == (300, 2)


def test_mean_state_applies_eof():
    state = MeanState()
    state.apply(EofResult("client_1", emitter_id=0).to_tlv())
    state.apply(EofResult("client_1", emitter_id=0).to_tlv())
    assert not state.is_complete(2)
    state.apply(EofResult("client_1", emitter_id=1).to_tlv())
    assert state.is_complete(2)
    assert (state.sum, state.n) == (0, 0)


@pytest.mark.parametrize("cut", [1, 4])
def test_mean_state_from_bytes_rejects_short(cut):
    data = MeanState(1, 1, [0]).to_bytes()
    with pytest.raises(CorruptRecordError):
        MeanState.from_bytes(data[:-cut])


def test_mean_state_from_bytes_rejects_trailing_bytes():
    with pytest.raises(CorruptRecordError):
        MeanState.from_bytes(MeanState(1, 1, [0]).to_bytes() + b"x")


def test_eof_record_id_is_per_emitter():
    assert eof_record_id(0) == eof_record_id(0)
    assert eof_record_id(0) != eof_record_id(1)


# ------------------------------------------------- estado por cliente


def _new_worker(state_dir):
    return MeanAggregation(input_exchange=FakeQueue(), output_queue=FakeQueue(), state_dir=str(state_dir))


def _batch(batch_id, *articles):
    return BatchResult("client_1", list(articles), batch_id).to_tlv()


def test_client_store_lives_under_state_dir(tmp_path):
    worker = _new_worker(tmp_path)
    store, _ = worker._client("client_1")
    store.log("b/0", _batch("b/0", ArticleWordCount("client_1", "a1", 100, 2019)))
    store.close()
    assert (tmp_path / "client_1" / "wal.log").exists()


def test_client_is_recovered_lazily_and_cached(tmp_path):
    worker = _new_worker(tmp_path)
    assert worker.clients == {}
    first = worker._client("client_1")
    assert worker._client("client_1") is first
    first[0].close()


def test_client_recovers_existing_state(tmp_path):
    worker = _new_worker(tmp_path)
    store, state = worker._client("client_1")
    payload = _batch("b/0", ArticleWordCount("client_1", "a1", 100, 2019))
    store.log("b/0", payload)
    state.apply(payload)
    store.close()

    store, state = _new_worker(tmp_path)._client("client_1")
    assert (state.sum, state.n) == (100, 1)
    assert store.is_processed("b/0")
    store.close()


# ------------------------------------------------- recovery al arrancar


@pytest.fixture(autouse=True)
def _two_upstreams(monkeypatch):
    """Con el default (0) todo cliente recuperado estaría "completo"."""
    monkeypatch.setattr("workers.mean_aggregation.src.main.UPSTREAM_AMOUNT", 2)


def _log_one_batch(state_dir, client_id="client_1"):
    worker = _new_worker(state_dir)
    store, _ = worker._client(client_id)
    store.log("b/0", _batch("b/0", ArticleWordCount("client_1", "a1", 100, 2019)))
    store.close()


def test_startup_without_state_dir(tmp_path):
    worker = _new_worker(tmp_path / "no_existe")
    assert worker.clients == {}
    assert worker.finished == set()


def test_startup_recovers_unfinished_client(tmp_path):
    _log_one_batch(tmp_path)

    worker = _new_worker(tmp_path)
    assert "client_1" in worker.clients
    store, state = worker.clients["client_1"]
    assert (state.sum, state.n) == (100, 1)
    store.close()


def test_startup_marks_finished_and_cleans_up(tmp_path):
    _log_one_batch(tmp_path)
    client_dir = tmp_path / "client_1"
    (client_dir / "snapshot.bin").write_bytes(b"viejo")
    (client_dir / "snapshot.bin.tmp").write_bytes(b"basura")
    (client_dir / "finished.bin").write_bytes(b"")

    worker = _new_worker(tmp_path)
    assert worker.finished == {"client_1"}
    assert "client_1" not in worker.clients
    assert sorted(p.name for p in client_dir.iterdir()) == ["finished.bin"]


def test_startup_ignores_loose_files(tmp_path):
    (tmp_path / "suelto.txt").write_bytes(b"x")
    worker = _new_worker(tmp_path)
    assert worker.clients == {}
    assert worker.finished == set()


# ------------------------------------------- process_message y emisión

from common.protocol.partial_results import Top20

MAIN = "workers.mean_aggregation.src.main"


def _process(worker, body):
    handler = FakeAckHandler()
    worker.process_message(body, handler.ack, handler.nack)
    return handler


def _eof(emitter_id):
    return EofResult("client_1", emitter_id=emitter_id).to_tlv()


def _crash(worker):
    """Simula que el proceso murió: el SO cierra sus archivos, nada más."""
    for store, _ in worker.clients.values():
        store.close()


def test_duplicate_batch_is_applied_once(tmp_path):
    worker = _new_worker(tmp_path)
    body = _batch("b/0", ArticleWordCount("client_1", "a1", 100, 2019))
    assert _process(worker, body).acked
    assert _process(worker, body).acked
    _, state = worker.clients["client_1"]
    assert (state.sum, state.n) == (100, 1)
    _crash(worker)


def test_duplicate_eof_does_not_complete(tmp_path):
    worker = _new_worker(tmp_path)
    _process(worker, _eof(0))
    assert _process(worker, _eof(0)).acked
    assert "client_1" not in worker.finished
    assert worker.output_queue.sent_bytes == []
    _crash(worker)


def test_message_for_finished_client_is_discarded(tmp_path):
    worker = _new_worker(tmp_path)
    worker.finished.add("client_1")
    handler = _process(worker, _batch("b/0", ArticleWordCount("client_1", "a1", 100, 2019)))
    assert handler.acked and not handler.nacked
    assert "client_1" not in worker.clients


def test_unparseable_message_is_acked(tmp_path):
    handler = _process(_new_worker(tmp_path), b"\xff basura")
    assert handler.acked and not handler.nacked


def test_unknown_type_is_acked(tmp_path):
    worker = _new_worker(tmp_path)
    handler = _process(worker, Top20("client_1", "w", 1).to_tlv())
    assert handler.acked and not handler.nacked
    assert worker.clients == {}


def test_eof_without_emitter_is_discarded(tmp_path):
    worker = _new_worker(tmp_path)
    handler = _process(worker, EofResult("client_1").to_tlv())
    assert handler.acked and not handler.nacked
    assert worker.clients == {}


def test_checkpoint_every_interval(tmp_path, monkeypatch):
    monkeypatch.setattr(f"{MAIN}.CHECKPOINT_INTERVAL", 2)
    worker = _new_worker(tmp_path)
    snapshot = tmp_path / "client_1" / "snapshot.bin"
    _process(worker, _batch("b/0", ArticleWordCount("client_1", "a1", 100, 2019)))
    assert not snapshot.exists()
    _process(worker, _batch("b/1", ArticleWordCount("client_1", "a2", 200, 2019)))
    assert snapshot.exists()
    _crash(worker)


def test_emits_in_batches_with_fixed_ids(tmp_path, monkeypatch):
    monkeypatch.setattr(f"{MAIN}.BATCH_SIZE", 2)
    monkeypatch.setattr(f"{MAIN}.ID", 0)
    worker = _new_worker(tmp_path)
    _process(worker, _batch("b/0", ArticleWordCount("client_1", "old", 10, 2019)))
    _process(worker, _batch("b/1", *[
        ArticleWordCount("client_1", f"new{i}", 100 + i, 2021) for i in range(5)
    ]))
    _process(worker, _eof(0))
    _process(worker, _eof(1))

    sent = worker.output_queue.sent_objects
    batches, eof = sent[:-1], sent[-1]
    assert [b.batch_id for b in batches] == ["mean_agg_0/0", "mean_agg_0/1", "mean_agg_0/2"]
    assert [len(b.results) for b in batches] == [2, 2, 1]
    assert [a.url for b in batches for a in b.results] == [f"new{i}" for i in range(5)]
    assert isinstance(eof, EofResult) and eof.emitter_id == 0


def test_finish_leaves_only_finished_marker(tmp_path):
    worker = _new_worker(tmp_path)
    _process(worker, _batch("b/0", ArticleWordCount("client_1", "a1", 100, 2019)))
    _process(worker, _eof(0))
    assert _process(worker, _eof(1)).acked

    assert worker.finished == {"client_1"}
    assert "client_1" not in worker.clients
    assert sorted(p.name for p in (tmp_path / "client_1").iterdir()) == ["finished.bin"]


MESSAGES = [
    _batch("b/0", ArticleWordCount("client_1", "a", 100, 2019), ArticleWordCount("client_1", "b", 300, 2021)),
    _batch("b/1", ArticleWordCount("client_1", "c", 200, 2020), ArticleWordCount("client_1", "d", 50, 2022),
           ArticleWordCount("client_1", "e", 400, 2023)),
    _eof(0),
    _batch("b/2", ArticleWordCount("client_1", "f", 151, 2021)),
    _eof(1),
]


def _run(state_dir, messages):
    worker = _new_worker(state_dir)
    for body in messages:
        _process(worker, body)
    return worker


def test_kill_mid_client_matches_uninterrupted_run(tmp_path, monkeypatch):
    monkeypatch.setattr(f"{MAIN}.CHECKPOINT_INTERVAL", 2)  # que el recovery use snapshot + offset
    expected = _run(tmp_path / "a", MESSAGES).output_queue.sent_bytes
    assert [a.url for a in flat_objects(_run(tmp_path / "c", MESSAGES).output_queue)
            if isinstance(a, LongArticle)] == ["b", "e", "f"]

    first = _run(tmp_path / "b", MESSAGES[:3])
    assert first.output_queue.sent_bytes == []
    _crash(first)
    # el último mensaje antes de la caída no se ackeó (o sí): vuelve igual
    second = _run(tmp_path / "b", MESSAGES[2:])
    assert second.output_queue.sent_bytes == expected


def test_crash_before_finished_marker_reemits_identically(tmp_path, monkeypatch):
    def fail(path, data):
        raise OSError("caida antes de finished.bin")

    worker = _new_worker(tmp_path)
    for body in MESSAGES[:-1]:
        _process(worker, body)
    monkeypatch.setattr("common.persistence.stateful_node.atomic_write", fail)
    handler = FakeAckHandler()
    with pytest.raises(OSError):
        worker.process_message(MESSAGES[-1], handler.ack, handler.nack)
    assert not handler.acked
    first_emission = worker.output_queue.sent_bytes
    _crash(worker)
    monkeypatch.undo()
    monkeypatch.setattr(f"{MAIN}.UPSTREAM_AMOUNT", 2)

    recovered = _new_worker(tmp_path)  # el recovery re-emite al arrancar
    assert recovered.output_queue.sent_bytes == first_emission
    assert recovered.finished == {"client_1"}
    assert _process(recovered, MESSAGES[-1]).acked  # el EOF redelivered se descarta
    assert recovered.output_queue.sent_bytes == first_emission

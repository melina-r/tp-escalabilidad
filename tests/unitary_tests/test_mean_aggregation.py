"""

Mean Aggregation Tests
Este worker recibe los ArticleWordCount y los suma según el artículo.
Cuando recibe todos los EOF de los upstreams, calcula el promedio de los articulos anteriores a 2020 y para cada articulo con año mayor a 2020, si supera el promedio emite un struct LongArticle con url y fecha de modificación.

Funcionamiento esperado:
- Recibe structs de tipo ArticleWordCount y EofResult.
- Para cada ArticleWordCount, acumula la cantidad de palabras por artículo.
- Si recibe un articulo con año menor o igual a 2020 actualiza los contadores de cantidad de palabras y cantidad de articulos.
- Si recibe un articulo con año mayor a 2020, lo almacena para su posterior evaluación.
- Al recibir un EofResult, verifica si ya recibió un Eof de todos los upstreams. Si es así, calcula el promedio de palabras por artículo para los artículos hasta 2020 y emite un struct LongArticle por cada artículo con año mayor a 2020 que supere el promedio.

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

    # Simulate receiving EofResult from both queues
    eof_result = EofResult(client="client_1").to_tlv()

    worker.process_message(
        body=eof_result,
        ack=ack_handler.ack,
        nack=ack_handler.nack,
    )

    worker.process_message(
        body=eof_result,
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

    # Simulate receiving EofResult from both queues
    eof_result = EofResult(client="client_1").to_tlv()

    worker.process_message(
        body=eof_result,
        ack=ack_handler.ack,
        nack=ack_handler.nack,
    )

    worker.process_message(
        body=eof_result,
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

    # Simulate receiving EofResult from both queues
    eof_result = EofResult(client="client_1").to_tlv()

    worker.process_message(
        body=eof_result,
        ack=ack_handler.ack,
        nack=ack_handler.nack,
    )

    worker.process_message(
        body=eof_result,
        ack=ack_handler.ack,
        nack=ack_handler.nack,
    )

    # Check that the output queue has no LongArticle messages since there are no articles before 2020
    long_articles = [m for m in flat_objects(worker.output_queue) if isinstance(m, LongArticle)]
    assert len(long_articles) == 0


# ------------------------------------------------------------- MeanState

from common.persistence.wal import CorruptRecordError
from workers.mean_aggregation.src.main import MeanState, eof_record_id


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

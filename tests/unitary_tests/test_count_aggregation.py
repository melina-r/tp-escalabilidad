"""

Count Aggregation Tests
Este worker se encarga de recibir los WordCount y agregarlos por palabra, generando un struct WordCount con la cantidad total de apariciones de cada palabra y el idioma en el que fue encontrada.

Debe esperar a recibir los EOF esperados y todos los batches que prometen antes de emitir los resultados a la cola de salida.

Funcionamiento esperado:
- Recibe structs de tipo WordCount y EofResult.
- Para cada WordCount, acumula la cantidad de apariciones por palabra y actualiza el registro de idiomas.
- Al recibir un EofResult, verifica si ya recibió los EOF esperados y todos los batches que prometen. Si es así, emite un struct WordCount por cada palabra contada.

"""
import pytest

from common.protocol.partial_results import BatchResult, EofResult, WordCount
from tests.utils.fakes import FakeAckHandler, FakeQueue

from workers.count_aggregation.src.main import CountAggregation


@pytest.fixture
def count_aggregation_setup(monkeypatch, tmp_path):
    """Fixture que crea las colas fake y la instancia de CountAggregation."""
    monkeypatch.setattr("workers.count_aggregation.src.main.UPSTREAM_AMOUNT", 2)
    word_counter_queue = FakeQueue()
    article_word_counter_queue = FakeQueue()
    ack_handler = FakeAckHandler()

    worker = CountAggregation(
        input_exchange=FakeQueue(),
        output_queue=FakeQueue(),
        state_dir=str(tmp_path),
    )
    return worker, word_counter_queue, article_word_counter_queue, ack_handler

def test_count_aggregation_accumulates_counts(count_aggregation_setup, monkeypatch):
    monkeypatch.setattr("workers.count_aggregation.src.main.BATCH_SIZE", 1)
    """Test that the CountAggregation correctly accumulates counts and emits WordCount messages."""
    worker, _, _, ack_handler = count_aggregation_setup

    # Simulate receiving WordCount messages from both queues
    word_count_1 = WordCount(client="client_1", word="shusha", count=3, lang={"en": 1, "fr": 0})
    word_count_2 = WordCount(client="client_1", word="palace", count=2, lang={"en": 1, "fr": 0})
    word_count_3 = WordCount(client="client_1", word="shusha", count=1, lang={"en": 0, "fr": 1})

    # Process a batched message and a standalone message for compatibility.
    worker.process_message(
        body=BatchResult("client_1", [word_count_1, word_count_2], "test/0").to_tlv(),
        ack=ack_handler.ack,
        nack=ack_handler.nack,
    )
    worker.process_message(
        body=BatchResult("client_1", [word_count_3], "test/1").to_tlv(),
        ack=ack_handler.ack,
        nack=ack_handler.nack,
    )

    # Simulate receiving EofResult from both queues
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

    # Check that emitted data is batched and the EOF remains a standalone message.
    output = worker.output_exchange.sent_objects
    batches = [message for message in output if isinstance(message, BatchResult)]
    assert len(batches) == 2
    assert all(len(batch.results) == 1 for batch in batches)
    assert isinstance(output[-1], EofResult)
    words = {
        item.word: item
        for message in output
        for item in (message.results if isinstance(message, BatchResult) else [])
        if isinstance(item, WordCount)
    }
    assert len(words) == 2
    assert words["shusha"].count == 4
    assert words["shusha"].lang == {"en": 1, "fr": 1}
    assert words["palace"].count == 2
    assert words["palace"].lang == {"en": 1, "fr": 0}


# ------------------------------------------------------------- CountState

from common.persistence.wal import CorruptRecordError
from workers.count_aggregation.src.main import CountState


def _batch(*items):
    return BatchResult("client_1", list(items), "b/0").to_tlv()


def test_count_state_applies_batches_and_eofs():
    state = CountState()
    state.apply(_batch(
        WordCount("client_1", "shusha", 3, {"en": 1, "fr": 0}),
        WordCount("client_1", "palace", 2, {"en": 1, "fr": 0}),
        WordCount("client_1", "shusha", 1, {"en": 0, "fr": 1}),
    ))
    assert state.words == {"shusha": [4, 1, 1], "palace": [2, 1, 0]}
    state.apply(EofResult("client_1", emitter_id=0).to_tlv())
    state.apply(EofResult("client_1", emitter_id=0).to_tlv())
    assert not state.is_complete(2)
    state.apply(EofResult("client_1", emitter_id=1).to_tlv())
    assert state.is_complete(2)


@pytest.mark.parametrize("state", [
    CountState(),
    CountState({"a": [1, 1, 0], "ñandú": [2**40, 3, 2**33]}, [1, 0]),
])
def test_count_state_roundtrip(state):
    restored = CountState.from_bytes(state.to_bytes())
    assert (restored.words, restored.eof_emitters) == (state.words, state.eof_emitters)


@pytest.mark.parametrize("cut", [1, 4, 20])
def test_count_state_from_bytes_rejects_truncated(cut):
    data = CountState({"abc": [1, 1, 0]}, [0]).to_bytes()
    with pytest.raises(CorruptRecordError):
        CountState.from_bytes(data[:-cut])


def test_count_state_from_bytes_rejects_trailing_bytes():
    with pytest.raises(CorruptRecordError):
        CountState.from_bytes(CountState().to_bytes() + b"x")


# ------------------------------------------- persistencia y recovery

from tests.utils.fakes import FakeAckHandler as _Ack

CMAIN = "workers.count_aggregation.src.main"


def _new(state_dir):
    return CountAggregation(input_exchange=FakeQueue(), output_queue=FakeQueue(), state_dir=str(state_dir))


def _run(state_dir, messages):
    worker = _new(state_dir)
    for body in messages:
        worker.process_message(body, _Ack().ack, _Ack().nack)
    return worker


def _crash(worker):
    for store, _ in worker.clients.values():
        store.close()


def _eof(emitter_id):
    return EofResult("client_1", emitter_id=emitter_id).to_tlv()


MESSAGES = [
    _batch(WordCount("client_1", "b", 2, {"en": 2, "fr": 0}), WordCount("client_1", "a", 1, {"en": 0, "fr": 1})),
    BatchResult("client_1", [WordCount("client_1", "b", 1, {"en": 0, "fr": 1})], "b/1").to_tlv(),
    _eof(0),
    BatchResult("client_1", [WordCount("client_1", "c", 5, {"en": 5, "fr": 0})], "b/2").to_tlv(),
    _eof(1),
]


def test_duplicates_are_applied_once(tmp_path):
    worker = _run(tmp_path, [MESSAGES[0], MESSAGES[0], _eof(0), _eof(0)])
    _, state = worker.clients["client_1"]
    assert state.words == {"b": [2, 2, 0], "a": [1, 0, 1]}
    assert not state.is_complete(2)
    _crash(worker)


def test_emission_is_sorted_with_fixed_ids_and_routing(tmp_path, monkeypatch):
    monkeypatch.setattr(f"{CMAIN}.BATCH_SIZE", 2)
    monkeypatch.setattr(f"{CMAIN}.JOIN_AMOUNT", 2)
    out = _run(tmp_path, MESSAGES).output_exchange
    batches = out.sent_objects[:-1]
    assert [b.batch_id for b in batches] == ["count_agg_0/0", "count_agg_0/1"]
    assert [w.word for b in batches for w in b.results] == ["a", "b", "c"]
    assert len(set(out.routing_keys)) == 1 and out.routing_keys[0] in ("join_0", "join_1")
    assert isinstance(out.sent_objects[-1], EofResult)


def test_kill_mid_client_matches_uninterrupted_run(tmp_path, monkeypatch):
    monkeypatch.setattr(f"{CMAIN}.CHECKPOINT_INTERVAL", 2)  # recovery con snapshot + WAL
    expected = _run(tmp_path / "a", MESSAGES).output_exchange.sent_bytes

    first = _run(tmp_path / "b", MESSAGES[:3])
    assert first.output_exchange.sent_bytes == []
    _crash(first)
    second = _run(tmp_path / "b", MESSAGES[2:])  # el último mensaje vuelve duplicado
    assert second.output_exchange.sent_bytes == expected
    assert second.finished == {"client_1"}


def test_standalone_word_count_is_discarded(tmp_path):
    worker = _new(tmp_path)
    handler = _Ack()
    worker.process_message(WordCount("client_1", "a", 1).to_tlv(), handler.ack, handler.nack)
    assert handler.acked and not handler.nacked and worker.clients == {}


@pytest.fixture(autouse=True)
def _two_upstreams(monkeypatch):
    """Con el default (0) todo cliente recuperado estaría "completo"."""
    monkeypatch.setattr(f"{CMAIN}.UPSTREAM_AMOUNT", 2)

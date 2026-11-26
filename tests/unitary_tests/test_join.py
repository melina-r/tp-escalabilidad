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


def flat_objects(queue):
    """Aplana los items de los BatchResult emitidos."""
    return [
        item
        for m in queue.sent_objects
        for item in (m.results if isinstance(m, BatchResult) else [m])
    ]


@pytest.fixture
def join_setup(monkeypatch):
    """Fixture que inicializa el worker Join con su cola fake y handler de ACK."""
    monkeypatch.setattr("workers.join.src.main.UPSTREAM_AMOUNT", 1)
    results_queue = FakeQueue()
    ack_handler = FakeAckHandler()
    worker = Join(output_queue=results_queue)
    return worker, results_queue, ack_handler


def test_join_accumulates_without_emitting_before_eof(join_setup):
    worker, results_queue, ack_handler = join_setup

    word_msg = WordCount(
        client="client_1", word="hotel", count=15, lang={"en": 10, "fr": 5}
    )

    worker.process_data_message(
        body=word_msg.to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack
    )

    # Durante la acumulación no debe emitirse nada
    assert ack_handler.acked is True
    assert len(results_queue.sent_objects) == 0


def test_join_q3_shared_words_filter_on_eof(join_setup):
    worker, results_queue, ack_handler = join_setup

    # 1. "hotel": en ambos idiomas -> DEBE EMITIRSE para Q3
    msg_hotel = WordCount(
        client="client_1", word="hotel", count=15, lang={"en": 10, "fr": 5}
    )
    # 2. "apple": solo inglés -> NO debe emitirse para Q3
    msg_apple = WordCount(
        client="client_1", word="apple", count=10, lang={"en": 10, "fr": 0}
    )
    # 3. "croissant": solo francés -> NO debe emitirse para Q3
    msg_croissant = WordCount(
        client="client_1", word="croissant", count=5, lang={"en": 0, "fr": 5}
    )

    worker.process_data_message(
        BatchResult("client_1", [msg_hotel, msg_apple, msg_croissant], "test/0").to_tlv(),
        ack=lambda: None,
        nack=lambda: None,
    )

    # Enviar EOF para activar la emisión de resultados
    eof = EofResult(client="client_1")
    worker.process_data_message(
        eof.to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack
    )

    assert ack_handler.acked is True

    # Filtrar únicamente los objetos de tipo SharedWord (Q3)
    shared_words = [obj for obj in flat_objects(results_queue) if isinstance(obj, SharedWord)]

    assert len(shared_words) == 1
    assert shared_words[0].word == "hotel"
    assert shared_words[0].client == "client_1"


def test_join_q4_top_20_words_ordering_and_limit(join_setup):
    worker, results_queue, ack_handler = join_setup

    # Generar 25 palabras con conteos del 1 al 25
    for i in range(1, 26):
        msg = WordCount(
            client="client_1", word=f"word_{i}", count=i, lang={"en": i, "fr": 0}
        )
        worker.process_data_message(msg.to_tlv(), ack=lambda: None, nack=lambda: None)

    # Trigger con EOF
    eof = EofResult(client="client_1")
    worker.process_data_message(
        eof.to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack
    )

    # Filtrar resultados de Q4 (TopWord)
    top_words = [obj for obj in flat_objects(results_queue) if isinstance(obj, Top20)]

    # Verificar que solo emite exactamente 20 palabras
    assert len(top_words) == 20

    # La primera debe ser la palabra de mayor conteo (word_25 con count=25)
    assert top_words[0].word == "word_25"
    assert top_words[0].count == 25

    # La última debe ser la número 20 en frecuencia (word_6 con count=6)
    assert top_words[-1].word == "word_6"
    assert top_words[-1].count == 6

    # Verificar orden estricto descendente
    counts = [tw.count for tw in top_words]
    assert counts == sorted(counts, reverse=True)


def test_join_emits_eof_after_results(join_setup):
    worker, results_queue, ack_handler = join_setup

    msg = WordCount(client="client_1", word="test", count=5, lang={"en": 3, "fr": 2})
    worker.process_data_message(msg.to_tlv(), ack=lambda: None, nack=lambda: None)

    eof = EofResult(client="client_1")
    worker.process_data_message(
        eof.to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack
    )

    # El último objeto enviado a la cola debe ser el EofResult
    last_message = results_queue.sent_objects[-1]
    assert isinstance(last_message, EofResult)
    assert last_message.client == "client_1"

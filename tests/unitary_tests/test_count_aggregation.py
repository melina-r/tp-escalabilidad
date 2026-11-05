"""

Count Aggregation Tests
Este worker se encarga de recibir los WordCount y agregarlos por palabra, generando un struct WordCount con la cantidad total de apariciones de cada palabra y el idioma en el que fue encontrada.

Debe esperar a recibir un Eof de cada WordCounter antes de emitir los resultados a la cola de salida.

Funcionamiento esperado:
- Recibe structs de tipo WordCount y EofResult.
- Para cada WordCount, acumula la cantidad de apariciones por palabra y actualiza el registro de idiomas.
- Al recibir un EofResult, verifica si ya recibió un Eof de todos los WordCounter. Si es así, emite un struct WordCount por cada palabra contada.

"""
import os

import pytest

from common.protocol.partial_results import EofResult, WordCount
from tests.utils.fakes import FakeAckHandler, FakeQueue

os.environ["UPSTREAM_AMOUNT"] = "2"
from workers.count_aggregation.src.main import CountAggregation


@pytest.fixture
def count_aggregation_setup():
    """Fixture que crea las colas fake y la instancia de CountAggregation."""
    word_counter_queue = FakeQueue()
    article_word_counter_queue = FakeQueue()
    ack_handler = FakeAckHandler()

    worker = CountAggregation(
        input_exchange=FakeQueue(),
        output_queue=FakeQueue(),
    )
    return worker, word_counter_queue, article_word_counter_queue, ack_handler

def test_count_aggregation_accumulates_counts(count_aggregation_setup):
    """Test that the CountAggregation correctly accumulates counts and emits WordCount messages."""
    worker, _, _, ack_handler = count_aggregation_setup

    # Simulate receiving WordCount messages from both queues
    word_count_1 = WordCount(client="client_1", word="shusha", count=3, lang={"en": 1, "fr": 0})
    word_count_2 = WordCount(client="client_1", word="palace", count=2, lang={"en": 1, "fr": 0})
    word_count_3 = WordCount(client="client_1", word="shusha", count=1, lang={"en": 0, "fr": 1})

    # Process WordCount messages
    worker.process_message(
        body=word_count_1.to_tlv(),
        ack=ack_handler.ack,
        nack=ack_handler.nack,
    )
    worker.process_message(
        body=word_count_2.to_tlv(),
        ack=ack_handler.ack,
        nack=ack_handler.nack,
    )
    worker.process_message(
        body=word_count_3.to_tlv(),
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

    eof_messages = [
        message
        for message in worker.output_queue.sent_objects
        if isinstance(message, EofResult)
    ]
    assert len(eof_messages) == 1

    # Check that the output queue has the expected WordCount messages
    words = {m.word: m for m in worker.output_queue.sent_objects if isinstance(m, WordCount)}
    assert len(words) == 2
    assert words["shusha"].count == 4
    assert words["shusha"].lang == {"en": 1, "fr": 1}
    assert words["palace"].count == 2
    assert words["palace"].lang == {"en": 1, "fr": 0}


def test_count_aggregation_waits_for_each_word_counter_replica(count_aggregation_setup):
    worker, _, _, ack_handler = count_aggregation_setup
    eof = EofResult("client_1").to_tlv()

    worker.process_message(eof, ack_handler.ack, ack_handler.nack)
    assert not any(
        isinstance(message, EofResult)
        for message in worker.output_queue.sent_objects
    )

    worker.process_message(eof, ack_handler.ack, ack_handler.nack)
    assert sum(
        isinstance(message, EofResult)
        for message in worker.output_queue.sent_objects
    ) == 1

    worker.process_message(eof, ack_handler.ack, ack_handler.nack)
    assert sum(
        isinstance(message, EofResult)
        for message in worker.output_queue.sent_objects
    ) == 1



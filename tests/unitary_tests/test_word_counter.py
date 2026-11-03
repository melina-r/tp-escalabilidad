# tests/test_word_counter.py
import pytest

from common.protocol.partial_results import CleanedWords, EofResult, WordCount
from tests.utils.fakes import FakeAckHandler, FakeQueue
from workers.word_counter.src.main import WordCounter


@pytest.fixture
def word_counter_setup():
    """Fixture que crea las dependencias y la instancia de WordCounter."""
    output_queue = FakeQueue()
    ack_handler = FakeAckHandler()
    worker = WordCounter(output_queue=output_queue)
    return worker, output_queue, ack_handler


def test_word_counter_english_words_emits_individual_counts(word_counter_setup):
    worker, output_queue, ack_handler = word_counter_setup

    cleaned_words = CleanedWords(
        client="client_1",
        in_language="en",
        url="https://example.com/article1",
        year=2019,
        words=["shusha", "palace"],
    )

    worker.process_data_message(
        body=cleaned_words.to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack
    )

    # Verificar ACK y cantidad de mensajes emitidos
    assert ack_handler.acked is True
    assert len(output_queue.sent_objects) == 2

    # Verificar el primer mensaje emitiendo 'shusha'
    msg1 = output_queue.sent_objects[0]
    assert isinstance(msg1, WordCount)
    assert msg1.client == "client_1"
    assert msg1.word == "shusha"
    assert msg1.count == 1
    assert msg1.lang == {"en": 1, "fr": 0}

    # Verificar el segundo mensaje emitiendo 'palace'
    msg2 = output_queue.sent_objects[1]
    assert isinstance(msg2, WordCount)
    assert msg2.word == "palace"
    assert msg2.count == 1
    assert msg2.lang == {"en": 1, "fr": 0}


def test_word_counter_multiple_occurrences_accumulates_counts(word_counter_setup):
    worker, output_queue, ack_handler = word_counter_setup

    cleaned_words = CleanedWords(
        client="client_1",
        in_language="en",
        url="https://example.com/article1",
        year=2019,
        words=["shusha", "palace", "shusha"],
    )

    worker.process_data_message(
        body=cleaned_words.to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack
    )

    assert ack_handler.acked is True
    assert len(output_queue.sent_objects) == 2

    # Verificar que 'shusha' tenga un conteo acumulado de 2
    shusha_msg = next(
        (msg for msg in output_queue.sent_objects if msg.word == "shusha"), None
    )
    assert shusha_msg is not None
    assert shusha_msg.count == 2
    assert shusha_msg.lang == {"en": 2, "fr": 0}

    # Verificar que 'palace' tenga un conteo de 1
    palace_msg = next(
        (msg for msg in output_queue.sent_objects if msg.word == "palace"), None
    )
    assert palace_msg is not None
    assert palace_msg.count == 1
    assert palace_msg.lang == {"en": 1, "fr": 0}


def test_word_counter_french_words_emits_french_language_flag(word_counter_setup):
    worker, output_queue, ack_handler = word_counter_setup

    cleaned_words = CleanedWords(
        client="client_2",
        in_language="fr",
        url="https://example.com/article2",
        year=2020,
        words=["château"],
    )

    worker.process_data_message(
        body=cleaned_words.to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack
    )

    assert ack_handler.acked is True
    assert len(output_queue.sent_objects) == 1

    msg = output_queue.sent_objects[0]
    assert isinstance(msg, WordCount)
    assert msg.client == "client_2"
    assert msg.word == "château"
    assert msg.count == 1
    assert msg.lang == {"en": 0, "fr": 1}


def test_word_counter_empty_words_list_emits_nothing(word_counter_setup):
    worker, output_queue, ack_handler = word_counter_setup

    cleaned_words = CleanedWords(
        client="client_1",
        in_language="en",
        url="https://example.com/article3",
        year=2021,
        words=[],
    )

    worker.process_data_message(
        body=cleaned_words.to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack
    )

    assert ack_handler.acked is True
    assert len(output_queue.sent_objects) == 0


def test_word_counter_eof_propagation(word_counter_setup):
    worker, output_queue, ack_handler = word_counter_setup

    eof_msg = EofResult(client="client_1")

    worker.process_data_message(
        body=eof_msg.to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack
    )

    assert ack_handler.acked is True
    assert len(output_queue.sent_objects) == 1
    assert isinstance(output_queue.sent_objects[0], EofResult)
    assert output_queue.sent_objects[0].client == "client_1"

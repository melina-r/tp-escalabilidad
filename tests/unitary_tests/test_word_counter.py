# tests/test_word_counter.py
import os
import pytest

# El worker lee env vars al importar — hay que setearlas antes del import
os.environ.setdefault("MOM_HOST", "fake")
os.environ.setdefault("WORD_COUNTER_CONTROL_EXCHANGE", "control_ex")
os.environ.setdefault("INPUT_QUEUE", "words_queue")
os.environ.setdefault("AGGREGATION_AMOUNT", "2")
os.environ.setdefault("AGGREGATION_PREFIX", "count_aggregation")

from common.protocol.partial_results import CleanedWords, EofResult, WordCount
from tests.utils.fakes import FakeQueue
from workers.word_counter.src.main import WordCounter


@pytest.fixture
def word_counter_setup():
    """Fixture que crea las dependencias y la instancia de WordCounter."""
    output_queue = FakeQueue()
    worker = WordCounter(
        input_queue=FakeQueue(),
        eof_exchange=FakeQueue(),
        eof_publisher=FakeQueue(),
        output_queue=output_queue,
    )
    return worker, output_queue, None


def test_word_counter_english_words_emits_individual_counts(word_counter_setup):
    worker, output_queue, _ = word_counter_setup

    cleaned_words = CleanedWords(client="client_1", in_language="en", url="...",
                                 year=2019, words=["shusha", "palace"])
    worker.process_data_message(body=cleaned_words.to_tlv(), ack=lambda: None, nack=lambda: None)

    assert len(output_queue.sent_objects) == 0
    assert worker.amount_by_word[("client_1", "shusha")].count == 1
    worker.process_data_message(body=EofResult("client_1").to_tlv(), ack=lambda: None, nack=lambda: None)
    msgs = [m for m in output_queue.sent_objects if isinstance(m, WordCount)]
    assert {w.word for w in msgs} == {"shusha", "palace"}


def test_word_counter_multiple_occurrences_accumulates_counts(word_counter_setup):
    worker, output_queue, _ = word_counter_setup

    cleaned_words = CleanedWords(
        client="client_1",
        in_language="en",
        url="https://example.com/article1",
        year=2019,
        words=["shusha","palace","shusha"],
    )

    worker.process_data_message(
        body=cleaned_words.to_tlv(), ack=lambda: None, nack=lambda: None
    )
    worker.process_data_message(body=EofResult("client_1").to_tlv(), ack=lambda: None, nack=lambda: None)

    msgs = {m.word: m for m in output_queue.sent_objects if isinstance(m, WordCount)}
    assert len(msgs) == 2

    # 'shusha' aparece 2 veces en el abstract pero cuenta 1 (dedup por artículo)
    assert msgs["shusha"].count == 1
    assert msgs["shusha"].lang == {"en": 1, "fr": 0}

    assert msgs["palace"].count == 1
    assert msgs["palace"].lang == {"en": 1, "fr": 0}


def test_word_counter_french_words_emits_french_language_flag(word_counter_setup):
    worker, output_queue, _ = word_counter_setup

    cleaned_words = CleanedWords(
        client="client_2",
        in_language="fr",
        url="https://example.com/article2",
        year=2020,
        words=["château"],
    )

    worker.process_data_message(
        body=cleaned_words.to_tlv(), ack=lambda: None, nack=lambda: None
    )
    worker.process_data_message(body=EofResult("client_2").to_tlv(), ack=lambda: None, nack=lambda: None)

    msgs = [m for m in output_queue.sent_objects if isinstance(m, WordCount)]
    assert len(msgs) == 1

    msg = msgs[0]
    assert msg.client == "client_2"
    assert msg.word == "château"
    assert msg.count == 1
    assert msg.lang == {"en": 0, "fr": 1}


def test_word_counter_empty_words_list_emits_nothing(word_counter_setup):
    worker, output_queue, _ = word_counter_setup

    cleaned_words = CleanedWords(
        client="client_1",
        in_language="en",
        url="https://example.com/article3",
        year=2021,
        words=[],
    )

    worker.process_data_message(
        body=cleaned_words.to_tlv(), ack=lambda: None, nack=lambda: None
    )
    worker.process_data_message(body=EofResult("client_1").to_tlv(), ack=lambda: None, nack=lambda: None)

    assert not any(isinstance(m, WordCount) for m in output_queue.sent_objects)


def test_word_counter_eof_propagation(word_counter_setup):
    worker, output_queue, _ = word_counter_setup

    eof_msg = EofResult(client="client_1")

    worker.process_data_message(
        body=eof_msg.to_tlv(), ack=lambda: None, nack=lambda: None
    )

    assert len(output_queue.sent_objects) == 1
    assert isinstance(output_queue.sent_objects[0], EofResult)
    assert output_queue.sent_objects[0].client == "client_1"

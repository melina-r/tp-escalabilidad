"""

WordCounter unit tests.
Este worker toma un struct CleanedWords y cuenta la cantidad de ocurrencias de cada palabra por cliente.
Además, lleva un registro de los idiomas en los que aparece cada palabra y la cantidad de artículos en los que aparece.

Funcionamiento esperado:
- Recibe structs de tipo CleanedWords y EofResult.
- Para cada CleanedWords, cuenta la cantidad de ocurrencias de cada palabra y actualiza el registro de idiomas.
- Acumula los resultados por cliente y palabras hasta recibir un EofResult para ese cliente.
- Al recibir un EofResult, emite un struct WordCount por cada palabra contada.
- Si recibe palabras duplicadas en un mismo artículo, solo cuenta una vez por artículo.
- Si recibe una palabra ya registrada debe incrementar su contador en el idioma correspondiente.
- Si recibe una palabra en un idioma distinto, debe actualizar el registro de idiomas y la cantidad de artículos en los que aparece.

"""
import pytest

from common.protocol.partial_results import BatchResult, CleanedWords, EofResult, WordCount
from tests.utils.fakes import FakeQueue
from workers.word_counter.src.main import WordCounter


def sent_word_counts(output_queue):
    results = []
    for message in output_queue.sent_objects:
        items = message.results if isinstance(message, BatchResult) else [message]
        results.extend(item for item in items if isinstance(item, WordCount))
    return results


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


def drive_eof(worker, client_id):
    """Simula el flujo completo de EOF: data broadcast + control + drain."""
    tlv = EofResult(client_id).to_tlv()
    worker.process_data_message(tlv, lambda: None, lambda: None)
    worker.eof_receiver(tlv, lambda: None, lambda: None)
    worker.input_queue.connection.run_callbacks()


def test_word_counter_english_words_emits_individual_counts(word_counter_setup):
    """Test that the WordCounter correctly counts English words and emits individual WordCount messages."""
    worker, output_queue, _ = word_counter_setup

    cleaned_words = CleanedWords(client="client_1", in_language="en", url="...",
                                 year=2019, words=["shusha", "palace"])
    worker.process_data_message(body=cleaned_words.to_tlv(), ack=lambda: None, nack=lambda: None)

    assert len(output_queue.sent_objects) == 0

    drive_eof(worker, "client_1")
    msgs = sent_word_counts(output_queue)
    assert {w.word for w in msgs} == {"shusha", "palace"}


def test_word_counter_multiple_occurrences_accumulates_counts(word_counter_setup):
    """Test that the WordCounter accumulates counts for multiple occurrences of the same word."""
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
    drive_eof(worker, "client_1")

    msgs = {m.word: m for m in sent_word_counts(output_queue)}
    assert len(msgs) == 2

    # 'shusha' aparece 2 veces en el abstract pero cuenta 1 (es el mismo artículo)
    assert msgs["shusha"].count == 1
    assert msgs["shusha"].lang == {"en": 1, "fr": 0}

    assert msgs["palace"].count == 1
    assert msgs["palace"].lang == {"en": 1, "fr": 0}


def test_word_counter_french_words_emits_french_language_flag(word_counter_setup):
    """Test that the WordCounter correctly counts French words and sets the language flag."""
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
    drive_eof(worker, "client_2")

    msgs = sent_word_counts(output_queue)
    assert len(msgs) == 1

    msg = msgs[0]
    assert msg.client == "client_2"
    assert msg.word == "château"
    assert msg.count == 1
    assert msg.lang == {"en": 0, "fr": 1}


def test_word_counter_mixed_languages_accumulates_language_flags(word_counter_setup):
    """Test that the WordCounter accumulates language flags for the same word in different languages."""
    worker, output_queue, _ = word_counter_setup

    # Primer artículo en inglés
    cleaned_words_en = CleanedWords(
        client="client_3",
        in_language="en",
        url="https://example.com/article3",
        year=2021,
        words=["palace"],
    )
    worker.process_data_message(
        body=cleaned_words_en.to_tlv(), ack=lambda: None, nack=lambda: None
    )

    # Segundo artículo en francés con la misma palabra
    cleaned_words_fr = CleanedWords(
        client="client_3",
        in_language="fr",
        url="https://example.com/article4",
        year=2021,
        words=["palace"],
    )
    worker.process_data_message(
        body=cleaned_words_fr.to_tlv(), ack=lambda: None, nack=lambda: None
    )

    drive_eof(worker, "client_3")

    msgs = sent_word_counts(output_queue)
    assert len(msgs) == 1

    msg = msgs[0]
    assert msg.client == "client_3"
    assert msg.word == "palace"
    assert msg.count == 2  # Aparece en dos artículos distintos
    assert msg.lang == {"en": 1, "fr": 1}


def test_word_counter_acumulates_counts_for_multiple_articles(word_counter_setup):
    """Test that the WordCounter accumulates counts for multiple articles from the same client."""
    worker, output_queue, _ = word_counter_setup

    # Primer artículo
    cleaned_words_article1 = CleanedWords(
        client="client_4",
        in_language="en",
        url="https://example.com/article5",
        year=2022,
        words=["shusha", "palace"],
    )
    worker.process_data_message(
        body=cleaned_words_article1.to_tlv(), ack=lambda: None, nack=lambda: None
    )

    # Segundo artículo con algunas palabras repetidas
    cleaned_words_article2 = CleanedWords(
        client="client_4",
        in_language="en",
        url="https://example.com/article6",
        year=2022,
        words=["shusha", "castle"],
    )
    worker.process_data_message(
        body=cleaned_words_article2.to_tlv(), ack=lambda: None, nack=lambda: None
    )

    drive_eof(worker, "client_4")

    msgs = {m.word: m for m in sent_word_counts(output_queue)}
    assert len(msgs) == 3

    assert msgs["shusha"].count == 2  # Aparece en dos artículos distintos
    assert msgs["shusha"].lang == {"en": 2, "fr": 0}

    assert msgs["palace"].count == 1
    assert msgs["palace"].lang == {"en": 1, "fr": 0}

    assert msgs["castle"].count == 1
    assert msgs["castle"].lang == {"en": 1, "fr": 0}


def test_word_counter_empty_words_list_emits_nothing(word_counter_setup):
    """Test that the WordCounter emits nothing for an empty words list."""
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
    drive_eof(worker, "client_1")

    assert sent_word_counts(output_queue) == []


def test_word_counter_eof_propagation(word_counter_setup):
    """Test that the WordCounter correctly propagates EOF messages."""
    worker, output_queue, _ = word_counter_setup

    eof_msg = EofResult(client="client_1")

    worker.process_data_message(
        body=eof_msg.to_tlv(), ack=lambda: None, nack=lambda: None
    )

    # El data EOF solo se broadcastea al control exchange
    assert len(worker.eof_publisher.sent_objects) == 1
    assert len(output_queue.sent_objects) == 0

    worker.eof_receiver(eof_msg.to_tlv(), lambda: None, lambda: None)
    worker.input_queue.connection.run_callbacks()

    assert len(output_queue.sent_objects) == 1
    assert isinstance(output_queue.sent_objects[0], EofResult)
    assert output_queue.sent_objects[0].client == "client_1"


def test_word_counter_emits_data_batches_before_eof(word_counter_setup, monkeypatch):
    monkeypatch.setattr("workers.word_counter.src.main.BATCH_SIZE", 1)
    worker, output_queue, _ = word_counter_setup
    cleaned = CleanedWords(
        client="client_1",
        in_language="en",
        url="...",
        year=2019,
        words=["one", "two"],
    )
    worker.process_data_message(cleaned.to_tlv(), lambda: None, lambda: None)
    drive_eof(worker, "client_1")

    messages = output_queue.sent_objects
    batches = [message for message in messages if isinstance(message, BatchResult)]
    assert len(batches) == 2
    assert all(len(batch.results) == 1 for batch in batches)
    assert all(isinstance(item, WordCount) for batch in batches for item in batch.results)
    assert isinstance(messages[-1], EofResult)

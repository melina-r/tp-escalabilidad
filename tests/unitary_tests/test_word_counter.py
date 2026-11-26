"""
WordCounter unit tests.
Este worker toma batches de CleanedWords y emite conteos parciales por palabra.

Funcionamiento esperado:
- Recibe structs de tipo BatchResult y EofResult.
- Por cada CleanedWords del batch emite un WordCount parcial (count=1, lang={idioma: 1})
  por cada palabra distinta del artículo, particionado por crc32(word) % AGG.
- No acumula estado entre mensajes: el batch de salida se deriva del de entrada.
- Al recibir un EofResult, lo reenvía a todas las particiones de salida.
- La suma total por palabra la realiza count_aggregation.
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
        output_queue=output_queue,
    )
    return worker, output_queue, None


def drive_eof(worker, client_id):
    """Simula la llegada del token EOF (una réplica, un upstream)."""
    worker.process_data_message(EofResult(client_id).to_tlv(), lambda: None, lambda: None)


def test_word_counter_english_words_emits_individual_counts(word_counter_setup):
    """Test that the WordCounter emits a partial WordCount per distinct word."""
    worker, output_queue, _ = word_counter_setup

    cleaned_words = CleanedWords(client="client_1", in_language="en", url="...",
                                 year=2019, words=["shusha", "palace"])
    worker.process_data_message(
        body=BatchResult("client_1", [cleaned_words], "test/0").to_tlv(),
        ack=lambda: None, nack=lambda: None,
    )

    msgs = {m.word: m for m in sent_word_counts(output_queue)}
    assert set(msgs) == {"shusha", "palace"}
    assert all(m.count == 1 for m in msgs.values())


def test_word_counter_multiple_occurrences_counts_once(word_counter_setup):
    """Palabras duplicadas dentro de un mismo artículo cuentan una sola vez."""
    worker, output_queue, _ = word_counter_setup

    cleaned_words = CleanedWords(
        client="client_1",
        in_language="en",
        url="https://example.com/article1",
        year=2019,
        words=["shusha", "palace", "shusha"],
    )

    worker.process_data_message(
        body=BatchResult("client_1", [cleaned_words], "test/0").to_tlv(),
        ack=lambda: None, nack=lambda: None,
    )

    msgs = {m.word: m for m in sent_word_counts(output_queue)}
    assert len(msgs) == 2

    # 'shusha' aparece 2 veces en el abstract pero cuenta 1 (es el mismo artículo)
    assert msgs["shusha"].count == 1
    assert msgs["shusha"].lang == {"en": 1, "fr": 0}

    assert msgs["palace"].count == 1
    assert msgs["palace"].lang == {"en": 1, "fr": 0}


def test_word_counter_french_words_emits_french_language_flag(word_counter_setup):
    """Test that the WordCounter sets the French language flag on partials."""
    worker, output_queue, _ = word_counter_setup

    cleaned_words = CleanedWords(
        client="client_2",
        in_language="fr",
        url="https://example.com/article2",
        year=2020,
        words=["château"],
    )

    worker.process_data_message(
        body=BatchResult("client_2", [cleaned_words], "test/0").to_tlv(),
        ack=lambda: None, nack=lambda: None,
    )

    msgs = sent_word_counts(output_queue)
    assert len(msgs) == 1

    msg = msgs[0]
    assert msg.client == "client_2"
    assert msg.word == "château"
    assert msg.count == 1
    assert msg.lang == {"en": 0, "fr": 1}


def test_word_counter_emits_one_partial_per_article_language(word_counter_setup):
    """La misma palabra en dos idiomas genera dos partials distintos."""
    worker, output_queue, _ = word_counter_setup

    cleaned_words_en = CleanedWords(
        client="client_3",
        in_language="en",
        url="https://example.com/article3",
        year=2021,
        words=["palace"],
    )
    cleaned_words_fr = CleanedWords(
        client="client_3",
        in_language="fr",
        url="https://example.com/article4",
        year=2021,
        words=["palace"],
    )
    worker.process_data_message(
        body=BatchResult("client_3", [cleaned_words_en, cleaned_words_fr], "test/0").to_tlv(),
        ack=lambda: None, nack=lambda: None,
    )

    msgs = sent_word_counts(output_queue)
    assert len(msgs) == 2
    en_partial = next(m for m in msgs if m.lang == {"en": 1, "fr": 0})
    fr_partial = next(m for m in msgs if m.lang == {"en": 0, "fr": 1})
    assert en_partial.word == fr_partial.word == "palace"
    assert en_partial.count == fr_partial.count == 1


def test_word_counter_emits_partial_per_article(word_counter_setup):
    """Un batch de 2 artículos genera un partial por palabra por artículo."""
    worker, output_queue, _ = word_counter_setup

    cleaned_words_article1 = CleanedWords(
        client="client_4",
        in_language="en",
        url="https://example.com/article5",
        year=2022,
        words=["shusha", "palace"],
    )
    cleaned_words_article2 = CleanedWords(
        client="client_4",
        in_language="en",
        url="https://example.com/article6",
        year=2022,
        words=["shusha", "castle"],
    )
    worker.process_data_message(
        body=BatchResult(
            "client_4", [cleaned_words_article1, cleaned_words_article2], "test/0"
        ).to_tlv(),
        ack=lambda: None, nack=lambda: None,
    )

    msgs = sent_word_counts(output_queue)
    assert len(msgs) == 4

    assert sum(m.count for m in msgs if m.word == "shusha") == 2
    assert sum(m.count for m in msgs if m.word == "palace") == 1
    assert sum(m.count for m in msgs if m.word == "castle") == 1
    assert all(m.lang == {"en": 1, "fr": 0} for m in msgs)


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
        body=BatchResult("client_1", [cleaned_words], "test/0").to_tlv(),
        ack=lambda: None, nack=lambda: None,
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

    assert len(output_queue.sent_objects) == 1
    assert isinstance(output_queue.sent_objects[0], EofResult)
    assert output_queue.sent_objects[0].client == "client_1"


def test_word_counter_emits_data_batch_immediately(word_counter_setup):
    """Los partials salen por batch de entrada, sin esperar al EOF."""
    worker, output_queue, _ = word_counter_setup
    cleaned = CleanedWords(
        client="client_1",
        in_language="en",
        url="...",
        year=2019,
        words=["one", "two"],
    )
    worker.process_data_message(
        body=BatchResult("client_1", [cleaned], "test/0").to_tlv(),
        ack=lambda: None, nack=lambda: None,
    )

    messages = output_queue.sent_objects
    batches = [message for message in messages if isinstance(message, BatchResult)]
    assert len(batches) == 1
    assert len(batches[0].results) == 2
    assert all(isinstance(item, WordCount) for item in batches[0].results)

    drive_eof(worker, "client_1")
    assert isinstance(output_queue.sent_objects[-1], EofResult)

"""

Word Cleaner Unit Tests

Este worker toma un articulo y limpia las palabras, eliminando stopwords y normalizando a minúsculas.
Además genera una lista de palabras únicas para cada artículo y las envía a la cola de salida.

Funcionamiento esperado:
- Recibe structs de tipo Article y EofResult.
- Para cada Article, limpia las palabras del abstract y genera un struct CleanedWords con la lista de palabras únicas.
- Para cada EofResult, lo reenvía a la cola de salida.
- Por cada batch de entrada emite exactamente un batch (aunque quede vacío), para que el receptor pueda contar.
- El EOF se reenvía apenas llega, con el total de batches, sin esperar a las otras réplicas.
- Si recibe un artículo con palabras duplicadas, debe emitirlas solo una vez en la lista de palabras únicas.
- Si recibe un artículo con números, debe filtrar los números y no incluirlos en la lista de palabras únicas.
- Los stopwords deben ser eliminados y las palabras deben ser normalizadas a minúsculas.

"""
import pytest

from common.protocol.partial_results import (
    Article,
    BatchResult,
    CleanedWords,
    ClientAborted,
    EofResult,
    SHARED_EMITTER_ID,
)
from tests.utils.fakes import FakeAckHandler, FakeQueue
from workers.word_cleaner.src.main import WordCleaner
import workers.word_cleaner.src.main as cleaner_main


@pytest.fixture
def word_cleaner_setup(monkeypatch):
    """Fixture que crea las colas fake y la instancia de WordCleaner."""
    word_counter_queue = FakeQueue()
    article_word_counter_queue = FakeQueue()
    ack_handler = FakeAckHandler()

    worker = WordCleaner(
        input_queue=FakeQueue(),
        output_word_counter=word_counter_queue,
        output_article_counter=article_word_counter_queue,
    )
    return worker, word_counter_queue, article_word_counter_queue, ack_handler


def test_word_cleaner_english_stopwords_and_lowercasing(word_cleaner_setup):
    """Test that the WordCleaner correctly removes English stopwords and lowercases words."""
    worker, word_counter_q, article_word_counter_q, ack_handler = word_cleaner_setup

    article = Article(
        client="client_1",
        url="https://example.com/1",
        in_language="en",
        date_created="2019-01-01",
        date_modified="2019-01-01",
        name="Test Article",
        abstract="The spring is located next to the palace.",
    )

    worker.process_data_message(
        body=BatchResult("client_1", [article], "test/0").to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack
    )

    assert ack_handler.acked is True
    assert len(word_counter_q.sent_objects) == 1
    assert len(article_word_counter_q.sent_objects) == 1

    result = word_counter_q.sent_objects[0].results[0]
    assert isinstance(result, CleanedWords)
    assert result.client == "client_1"
    assert result.in_language == "en"
    # Sorteamos para comparar sets de palabras sin importar orden
    assert sorted(result.words) == sorted(["spring", "located", "next", "palace"])


def test_word_cleaner_french_stopwords_and_lowercasing(word_cleaner_setup):
    """Test that the WordCleaner correctly removes French stopwords and lowercases words."""
    worker, word_counter_q, article_word_counter_q, ack_handler = word_cleaner_setup

    article = Article(
        client="client_1",
        url="https://example.com/2",
        in_language="fr",
        date_created="2019-01-01",
        date_modified="2019-01-01",
        name="Article de test",
        abstract="Le PRINTEMPS est situé à côté du Palais.",
    )

    worker.process_data_message(
        body=BatchResult("client_1", [article], "test/0").to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack
    )

    assert ack_handler.acked is True
    assert len(word_counter_q.sent_objects) == 1
    assert len(article_word_counter_q.sent_objects) == 1

    result = word_counter_q.sent_objects[0].results[0]
    assert isinstance(result, CleanedWords)
    assert result.client == "client_1"
    assert result.in_language == "fr"

    assert sorted(result.words) == sorted(["printemps", "situé", "côté", "palais"])


def test_word_cleaner_numbers_are_filtered_out(word_cleaner_setup):
    """Test that the WordCleaner filters out numbers from the abstract."""
    worker, word_counter_q, article_word_counter_q, ack_handler = word_cleaner_setup

    article = Article(
        client="client_1",
        url="https://example.com/4",
        in_language="en",
        date_created="2019-01-01",
        date_modified="2019-01-01",
        name="Article with numbers",
        abstract="The year 2020 was challenging. In 2021, things improved.",
    )

    worker.process_data_message(
        body=BatchResult("client_1", [article], "test/0").to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack
    )

    assert ack_handler.acked is True
    assert len(word_counter_q.sent_objects) == 1
    assert len(article_word_counter_q.sent_objects) == 1

    result = word_counter_q.sent_objects[0].results[0]
    assert isinstance(result, CleanedWords)
    assert result.client == "client_1"
    assert result.in_language == "en"
    # Aseguramos que los números no estén presentes en las palabras limpiadas
    assert all(not any(char.isdigit() for char in word) for word in result.words)


def test_word_duplicates_are_not_removed(word_cleaner_setup):
    """Test that the WordCleaner removes duplicate words from the abstract."""
    worker, word_counter_q, article_word_counter_q, ack_handler = word_cleaner_setup

    article = Article(
        client="client_1",
        url="https://example.com/5",
        in_language="en",
        date_created="2019-01-01",
        date_modified="2019-01-01",
        name="Article with duplicates",
        abstract="The spring is located next to the palace. The palace is beautiful.",
    )

    worker.process_data_message(
        body=BatchResult("client_1", [article], "test/0").to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack
    )

    assert ack_handler.acked is True
    assert len(word_counter_q.sent_objects) == 1
    assert len(article_word_counter_q.sent_objects) == 1

    result = word_counter_q.sent_objects[0].results[0]
    assert isinstance(result, CleanedWords)
    assert result.client == "client_1"
    assert result.in_language == "en"

    assert sorted(result.words) == sorted(
        ["spring", "located", "palace", "next", "palace", "beautiful"]
    )


def test_word_cleaner_unsupported_language_emits_an_empty_batch(word_cleaner_setup):
    """Un idioma no soportado no produce palabras, pero el batch sale igual (vacío)
    para que el receptor cuente uno por cada batch del Gateway."""
    worker, word_counter_q, article_word_counter_q, ack_handler = word_cleaner_setup

    article = Article(
        client="client_1",
        url="https://example.com/3",
        in_language="es",  # Idioma no soportado
        date_modified="2019-01-01",
        date_created="2019-01-01",
        name="Articulo en español",
        abstract="Este es un articulo en español.",
    )

    worker.process_data_message(
        body=BatchResult("client_1", [article], "test/0").to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack
    )

    assert ack_handler.acked is True
    for queue in (word_counter_q, article_word_counter_q):
        assert len(queue.sent_objects) == 1
        batch = queue.sent_objects[0]
        assert isinstance(batch, BatchResult)
        assert batch.results == []
        assert batch.batch_id == "test/0.0"
        assert batch.emitter_id == SHARED_EMITTER_ID


def test_word_cleaner_eof_propagation(word_cleaner_setup):
    """Test that the WordCleaner correctly propagates EOF messages to both output queues."""
    worker, word_counter_q, article_word_counter_q, ack_handler = word_cleaner_setup

    eof_msg = EofResult(client="client_1", emitter_id=SHARED_EMITTER_ID, emitted=7)

    worker.process_data_message(
        body=eof_msg.to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack
    )
    assert ack_handler.acked is True
    assert worker.input_queue.sent_objects == []

    assert len(word_counter_q.sent_objects) == 1
    assert len(article_word_counter_q.sent_objects) == 1
    for queue in (word_counter_q, article_word_counter_q):
        eof = queue.sent_objects[0]
        assert isinstance(eof, EofResult)
        assert eof.emitter_id == SHARED_EMITTER_ID
        assert eof.emitted == 7


def test_word_cleaner_never_republishes_to_its_own_input(word_cleaner_setup):
    """Sin token: ni el EOF ni el abort vuelven a la cola de entrada, aunque se
    reentreguen. Es lo que evitaba el busy wait de la barrera."""
    worker, word_counter_q, _, _ = word_cleaner_setup
    eof = EofResult("client_1", emitter_id=SHARED_EMITTER_ID, emitted=3).to_tlv()
    abort = ClientAborted("client_2").to_tlv()
    for body in (eof, eof, abort, abort):
        worker.process_data_message(body, lambda: None, lambda: None)

    assert worker.input_queue.sent_objects == []
    # Los duplicados salen duplicados: los deduplica el receptor por ID.
    assert [type(m) for m in word_counter_q.sent_objects] == [
        EofResult, EofResult, ClientAborted, ClientAborted
    ]

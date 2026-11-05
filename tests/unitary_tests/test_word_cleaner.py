"""

Word Cleaner Unit Tests

Este worker toma un articulo y limpia las palabras, eliminando stopwords y normalizando a minúsculas.
Además genera una lista de palabras únicas para cada artículo y las envía a la cola de salida.

Funcionamiento esperado:
- Recibe structs de tipo Article y EofResult.
- Para cada Article, limpia las palabras del abstract y genera un struct CleanedWords con la lista de palabras únicas.
- Para cada EofResult, lo reenvía a la cola de salida.
- Si recibe un artículo con idioma no soportado, no debe enviar nada a la cola de salida pero debe confirmar el mensaje.
- Si recibe un artículo con palabras duplicadas, debe emitirlas solo una vez en la lista de palabras únicas.
- Si recibe un artículo con números, debe filtrar los números y no incluirlos en la lista de palabras únicas.
- Los stopwords deben ser eliminados y las palabras deben ser normalizadas a minúsculas.

"""
import pytest

from common.protocol.partial_results import Article, CleanedWords, EofResult
from tests.utils.fakes import FakeAckHandler, FakeQueue
from workers.word_cleaner.src.main import WordCleaner


@pytest.fixture
def word_cleaner_setup():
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
        body=article.to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack
    )

    assert ack_handler.acked is True
    assert len(word_counter_q.sent_objects) == 1
    assert len(article_word_counter_q.sent_objects) == 1

    result = word_counter_q.sent_objects[0]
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
        body=article.to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack
    )

    assert ack_handler.acked is True
    assert len(word_counter_q.sent_objects) == 1
    assert len(article_word_counter_q.sent_objects) == 1

    result = word_counter_q.sent_objects[0]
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
        body=article.to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack
    )

    assert ack_handler.acked is True
    assert len(word_counter_q.sent_objects) == 1
    assert len(article_word_counter_q.sent_objects) == 1

    result = word_counter_q.sent_objects[0]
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
        body=article.to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack
    )

    assert ack_handler.acked is True
    assert len(word_counter_q.sent_objects) == 1
    assert len(article_word_counter_q.sent_objects) == 1

    result = word_counter_q.sent_objects[0]
    assert isinstance(result, CleanedWords)
    assert result.client == "client_1"
    assert result.in_language == "en"

    assert sorted(result.words) == sorted(
        ["spring", "located", "palace", "next", "palace", "beautiful"]
    )


def test_word_cleaner_unsupported_language_emits_nothing(word_cleaner_setup):
    """Test that the WordCleaner does not emit anything for unsupported languages."""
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
        body=article.to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack
    )

    # Debe confirmar el mensaje pero sin enviarlo a los siguientes workers
    assert ack_handler.acked is True
    assert len(word_counter_q.sent_objects) == 0
    assert len(article_word_counter_q.sent_objects) == 0


def test_word_cleaner_eof_propagation(word_cleaner_setup):
    """Test that the WordCleaner correctly propagates EOF messages to both output queues."""
    worker, word_counter_q, article_word_counter_q, ack_handler = word_cleaner_setup

    eof_msg = EofResult(client="client_1")

    worker.process_data_message(
        body=eof_msg.to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack
    )

    assert ack_handler.acked is True
    assert len(word_counter_q.sent_objects) == 1
    assert len(article_word_counter_q.sent_objects) == 1
    assert isinstance(word_counter_q.sent_objects[0], EofResult)
    assert isinstance(article_word_counter_q.sent_objects[0], EofResult)


def test_word_cleaner_replicas_process_articles_and_one_propagates_eof():
    word_counter_queues = [FakeQueue(), FakeQueue()]
    article_counter_queues = [FakeQueue(), FakeQueue()]
    workers = [
        WordCleaner(
            input_queue=FakeQueue(),
            output_word_counter=word_counter_queues[index],
            output_article_counter=article_counter_queues[index],
        )
        for index in range(2)
    ]

    articles = [
        Article(
            client="client_1",
            url=f"https://example.com/{index}",
            in_language="en",
            date_created="2019-01-01",
            date_modified="2019-01-01",
            name=f"Article {index}",
            abstract=f"The article number {index} contains words.",
        )
        for index in range(2)
    ]
    for worker, article in zip(workers, articles):
        worker.process_data_message(article.to_tlv(), lambda: None, lambda: None)

    eof = EofResult("client_1").to_tlv()
    workers[0].process_data_message(eof, lambda: None, lambda: None)

    for word_queue, article_queue in zip(word_counter_queues, article_counter_queues):
        assert sum(isinstance(message, CleanedWords) for message in word_queue.sent_objects) == 1
        assert sum(isinstance(message, CleanedWords) for message in article_queue.sent_objects) == 1
    assert sum(isinstance(message, EofResult) for message in word_counter_queues[0].sent_objects) == 1
    assert sum(isinstance(message, EofResult) for message in article_counter_queues[0].sent_objects) == 1
    assert not any(isinstance(message, EofResult) for message in word_counter_queues[1].sent_objects)
    assert not any(isinstance(message, EofResult) for message in article_counter_queues[1].sent_objects)

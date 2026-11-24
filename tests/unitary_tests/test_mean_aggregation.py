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
def mean_aggregation_setup(monkeypatch):
    """Fixture que crea las colas fake y la instancia de MeanAggregation."""
    monkeypatch.setattr("workers.mean_aggregation.src.main.UPSTREAM_AMOUNT", 2)
    word_counter_queue = FakeQueue()
    article_word_counter_queue = FakeQueue()
    ack_handler = FakeAckHandler()

    worker = MeanAggregation(
        input_exchange=FakeQueue(),
        output_queue=FakeQueue(),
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
        body=article_word_count_3.to_tlv(),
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
        body=article_word_count_1.to_tlv(),
        ack=ack_handler.ack,
        nack=ack_handler.nack,
    )
    worker.process_message(
        body=article_word_count_2.to_tlv(),
        ack=ack_handler.ack,
        nack=ack_handler.nack,
    )
    worker.process_message(
        body=article_word_count_3.to_tlv(),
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
        body=article_word_count_1.to_tlv(),
        ack=ack_handler.ack,
        nack=ack_handler.nack,
    )
    worker.process_message(
        body=article_word_count_2.to_tlv(),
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

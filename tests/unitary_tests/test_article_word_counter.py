import os
import pytest

# El worker lee env vars al importar — hay que setearlas antes del import
os.environ.setdefault("MOM_HOST", "fake")
os.environ.setdefault("ARTICLE_WC_CONTROL_EXCHANGE", "control_ex")
os.environ.setdefault("INPUT_QUEUE", "article_words_queue")
os.environ.setdefault("AGGREGATION_AMOUNT", "2")
os.environ.setdefault("AGGREGATION_PREFIX", "mean_aggregation")
os.environ.setdefault("BATCH_SIZE", "3")

from common.protocol.partial_results import CleanedWords
from tests.utils.fakes import FakeAckHandler, FakeQueue
from workers.article_word_counter.src.main import ArticleWordCounter


@pytest.fixture
def article_word_counter_setup():
    """Fixture que crea las colas fake y la instancia de ArticleWordCounter."""
    output_queue = FakeQueue()
    ack_handler = FakeAckHandler()

    worker = ArticleWordCounter(
        input_queue=FakeQueue(),
        eof_exchange=FakeQueue(),
        eof_publisher=FakeQueue(),
        output_queue=output_queue,
    )
    return worker, output_queue, ack_handler


def test_article_word_counter_counts_words_correctly(article_word_counter_setup):
    worker, output_queue, ack_handler = article_word_counter_setup

    cleaned = CleanedWords(
        client="client_1",
        in_language="en",
        url="https://example.com/article1",
        year=2019,
        words=["shusha", "palace", "garden"],
    )
    worker.process_data_message(body=cleaned.to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack)

    assert ack_handler.acked is True
    # Nada se envía todavía — el record queda acumulado en el batch
    assert len(output_queue.sent_objects) == 0
    record = worker.batches["client_1"][0]
    assert record.client == "client_1"
    assert record.url == "https://example.com/article1"
    assert record.word_count == 3
    assert record.year == 2019


def test_article_word_counter_counts_words_with_multiple_occurrences(article_word_counter_setup):
    """Q5 cuenta ocurrencias — "shusha" dos veces suma 2 (a diferencia de word_counter)."""
    worker, output_queue, ack_handler = article_word_counter_setup

    cleaned = CleanedWords(
        client="client_1",
        in_language="en",
        url="https://example.com/article1",
        year=2019,
        words=["shusha", "palace", "shusha"],
    )
    worker.process_data_message(body=cleaned.to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack)

    assert worker.batches["client_1"][0].word_count == 3


def test_article_word_counter_counts_articles_independently(article_word_counter_setup):
    """Cada artículo genera su propio record en el batch."""
    worker, output_queue, ack_handler = article_word_counter_setup

    for url, words in [
        ("https://example.com/a", ["one", "two"]),
        ("https://example.com/b", ["three"]),
    ]:
        cleaned = CleanedWords(client="client_1", in_language="en", url=url, year=2019, words=words)
        worker.process_data_message(body=cleaned.to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack)

    records = worker.batches["client_1"]
    assert len(records) == 2
    assert records[0].url == "https://example.com/a"
    assert records[0].word_count == 2
    assert records[1].url == "https://example.com/b"
    assert records[1].word_count == 1


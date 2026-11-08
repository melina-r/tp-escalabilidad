import os

import pytest

from common.protocol.partial_results import BatchResult, CleanedWords, EofResult
from tests.utils.fakes import FakeAckHandler, FakeQueue

os.environ.setdefault("AGGREGATION_AMOUNT", "2")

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


def drive_eof(worker, client_id):
    """Simula el flujo completo de EOF: data broadcast + control + drain."""
    tlv = EofResult(client_id).to_tlv()
    worker.process_data_message(tlv, lambda: None, lambda: None)
    worker.eof_receiver(tlv, lambda: None, lambda: None)
    worker.input_queue.connection.run_callbacks()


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


def test_article_word_counter_counts_each_word_once(article_word_counter_setup):
    """Q5 cuenta cada palabra una sola vez por abstract."""
    worker, output_queue, ack_handler = article_word_counter_setup

    cleaned = CleanedWords(
        client="client_1",
        in_language="en",
        url="https://example.com/article1",
        year=2019,
        words=["shusha", "palace", "shusha"],
    )
    worker.process_data_message(body=cleaned.to_tlv(), ack=ack_handler.ack, nack=ack_handler.nack)

    assert worker.batches["client_1"][0].word_count == 2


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


def test_article_word_counter_publishes_batch_before_eof(article_word_counter_setup):
    worker, output_queue, ack_handler = article_word_counter_setup
    cleaned = CleanedWords(
        client="client_1",
        in_language="en",
        url="https://example.com/article",
        year=2019,
        words=["one", "two"],
    )
    worker.process_data_message(cleaned.to_tlv(), ack_handler.ack, ack_handler.nack)
    drive_eof(worker, "client_1")

    messages = output_queue.sent_objects
    assert isinstance(messages[0], BatchResult)
    assert len(messages[0].results) == 1
    assert isinstance(messages[-1], EofResult)


def test_article_word_counter_flushes_full_batch(article_word_counter_setup, monkeypatch):
    monkeypatch.setattr("workers.article_word_counter.src.main.BATCH_SIZE", 1)
    worker, output_queue, ack_handler = article_word_counter_setup
    cleaned = CleanedWords(
        client="client_1",
        in_language="en",
        url="https://example.com/article",
        year=2019,
        words=["one"],
    )

    worker.process_data_message(cleaned.to_tlv(), ack_handler.ack, ack_handler.nack)

    messages = output_queue.sent_objects
    assert len(messages) == 1
    assert isinstance(messages[0], BatchResult)
    assert len(messages[0].results) == 1

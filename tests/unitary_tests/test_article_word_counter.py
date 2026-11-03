
import pytest

from common.protocol.partial_results import CleanedWords
from tests.utils.fakes import FakeAckHandler, FakeQueue
from workers.article_word_counter.src.main import ArticleWordCounter


@pytest.fixture
def article_word_counter_setup():
    """Fixture que crea las colas fake y la instancia de ArticleWordCounter."""
    output_queue = FakeQueue()
    ack_handler = FakeAckHandler()

    worker = ArticleWordCounter(output_queue=output_queue)
    return worker, output_queue, ack_handler


def test_article_word_counter_counts_words_correctly(article_word_counter_setup):
    pass


def test_article_word_counter_counts_words_with_multiple_occurrences(article_word_counter_setup):
    pass


def test_article_word_counter_counts_articles_independently(article_word_counter_setup):
    pass


import pytest
from utils.fakes import FakeAckHandler, FakeQueue

from common.protocol.partial_results import (
    Article,
    Before2020En,
    EofResult,
)
from workers.year_filter.src.main import YearFilter


def build_year_filter():
    year_filter = YearFilter.__new__(YearFilter)
    year_filter.output_queue = FakeQueue()
    year_filter.next_step_queue = FakeQueue()
    return year_filter


def article_bytes(language="en", date_modified="2019-05-10"):
    return Article(
        client="client_1",
        url="https://example.com/article",
        date_created="2019-05-10",
        date_modified=date_modified,
        in_language=language,
        name="Article",
        abstract="Abstract",
    ).to_tlv()


@pytest.mark.parametrize(
    "date_modified",
    ["2019-05-10", "2020-12-31 23:59:59"],
)
def test_english_article_until_2020_is_emitted_to_both_queues(date_modified):
    print(f"[YEAR_FILTER] Test english article until 2020 is emitted to both queues...")
    year_filter = build_year_filter()
    ack_handler = FakeAckHandler()

    year_filter.process_data_message(
        article_bytes(date_modified=date_modified),
        ack_handler.ack,
        ack_handler.nack,
    )

    assert len(year_filter.output_queue.sent_objects) == 1  # type: ignore
    assert isinstance(year_filter.output_queue.sent_objects[0], Before2020En)  # type: ignore
    assert len(year_filter.next_step_queue.sent_objects) == 1  # type: ignore
    assert isinstance(year_filter.next_step_queue.sent_objects[0], Article)  # type: ignore
    assert ack_handler.acked
    assert not ack_handler.nacked


def test_article_from_2021_is_only_emitted_to_next_step_queue():
    print(f"[YEAR_FILTER] Test article from 2021 is only emitted to next step queue...")
    year_filter = build_year_filter()
    ack_handler = FakeAckHandler()

    year_filter.process_data_message(
        article_bytes(date_modified="2021-01-01"),
        ack_handler.ack,
        ack_handler.nack,
    )

    assert year_filter.output_queue.sent_objects == []  # type: ignore
    assert len(year_filter.next_step_queue.sent_objects) == 1  # type: ignore
    assert isinstance(year_filter.next_step_queue.sent_objects[0], Article)  # type: ignore
    assert ack_handler.acked
    assert not ack_handler.nacked


def test_french_article_is_only_emitted_to_next_step_queue():
    print(f"[YEAR_FILTER] Test french article is only emitted to next step queue...")
    year_filter = build_year_filter()
    ack_handler = FakeAckHandler()

    year_filter.process_data_message(
        article_bytes(language="fr"),
        ack_handler.ack,
        ack_handler.nack,
    )


    assert year_filter.output_queue.sent_objects == []  # type: ignore
    assert len(year_filter.next_step_queue.sent_objects) == 1  # type: ignore
    assert isinstance(year_filter.next_step_queue.sent_objects[0], Article)  # type: ignore
    assert ack_handler.acked
    assert not ack_handler.nacked


def test_eof_is_forwarded_to_both_queues():
    print(f"[YEAR_FILTER] Test EOF is forwarded to both queues...")
    year_filter = build_year_filter()
    ack_handler = FakeAckHandler()
    eof = EofResult("client_1").to_tlv()

    year_filter.process_data_message(eof, ack_handler.ack, ack_handler.nack)

    assert len(year_filter.output_queue.sent_objects) == 1  # type: ignore
    assert isinstance(year_filter.output_queue.sent_objects[0], EofResult)  # type: ignore
    assert len(year_filter.next_step_queue.sent_objects) == 1  # type: ignore
    assert isinstance(year_filter.next_step_queue.sent_objects[0], EofResult)  # type: ignore
    assert ack_handler.acked
    assert not ack_handler.nacked


@pytest.mark.parametrize("date_modified", ["", "not-a-date"])
def test_invalid_date_is_handled_without_raising(date_modified):
    print(f"[YEAR_FILTER] Test invalid date is handled without raising...")
    year_filter = build_year_filter()
    ack_handler = FakeAckHandler()

    year_filter.process_data_message(
        article_bytes(date_modified=date_modified),
        ack_handler.ack,
        ack_handler.nack,
    )

    assert year_filter.output_queue.sent_objects == []  # type: ignore
    assert year_filter.next_step_queue.sent_objects == []  # type: ignore
    assert not ack_handler.acked
    assert ack_handler.nacked

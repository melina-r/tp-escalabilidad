"""

Year Filter Unit Tests

Este worker se encarga de resolver la consulta 1:
- Url y fecha de modificación para artículos escritos en inglés hasta 2020 inclusive.

Además, reenvia los artículos y eof a la siguiente etapa de pipeline.

Funcionamiento esperado:
- Recibe structs de tipo Article y EofResult y los reenvia tal cual.
- Si recibe un archivo con año <= 2020 debe enviar a la cola de salida un struct Before2020En con url y fecha de modificación.
- Si recibe un archivo con año > 2020 o idioma distinto de inglés, no debe enviar nada a la cola de salida.
- Debe enviar los resultados a la salida apenas termina de procesarlos, no espera un EOF.

"""

import json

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
    """Test that an English article with date_modified until 2020 is emitted to both queues."""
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
    """Test that an article from 2021 is only emitted to the next step queue."""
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
    """Test that a French article is only emitted to the next step queue."""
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
    """Test that an EOF message is forwarded to both queues."""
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
    """Test that an invalid date is handled without raising an exception."""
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


def test_invalid_message_is_handled_without_raising():
    """Test that an invalid message is handled without raising an exception."""
    year_filter = build_year_filter()
    ack_handler = FakeAckHandler()

    year_filter.process_data_message(
        b"invalid-message",
        ack_handler.ack,
        ack_handler.nack,
    )

    assert year_filter.output_queue.sent_objects == []  # type: ignore
    assert year_filter.next_step_queue.sent_objects == []  # type: ignore
    assert not ack_handler.acked
    assert ack_handler.nacked


def test_replicas_wait_for_all_distinct_done_messages_before_forwarding_eof():
    class FakeExchange(FakeQueue):
        def send(self, message, routing_key=None):
            super().send(message)

    replica_count = 3
    replicas = [
        YearFilter(
            input_queue=FakeQueue(),
            output_queue=FakeQueue(),
            next_step_queue=FakeQueue(),
            eof_exchange=FakeExchange(),
            eof_publisher=FakeExchange(),
            replica_count=replica_count,
            instance_id=f"replica-{index}",
        )
        for index in range(replica_count)
    ]
    client_id = "client_1"

    for replica in replicas:
        ack_handler = FakeAckHandler()
        replica.process_data_message(
            article_bytes(), ack_handler.ack, ack_handler.nack
        )
        assert ack_handler.acked

    ack_handler = FakeAckHandler()
    replicas[0].process_data_message(
        EofResult(client_id).to_tlv(), ack_handler.ack, ack_handler.nack
    )
    eof_event = json.loads(replicas[0].eof_publisher.sent_bytes[0])

    assert ack_handler.acked
    assert all(
        not any(isinstance(message, EofResult) for message in replica.output_queue.sent_objects)
        for replica in replicas
    )
    assert all(
        not any(isinstance(message, EofResult) for message in replica.next_step_queue.sent_objects)
        for replica in replicas
    )

    done_events = []
    for replica in replicas:
        replica._process_control_message(eof_event)
        done_events.append(json.loads(replica.eof_publisher.sent_bytes[-1]))

    coordinator = replicas[0]
    coordinator._process_control_message(done_events[0])
    coordinator._process_control_message(done_events[0])
    coordinator._process_control_message(done_events[1])
    assert not any(
        isinstance(message, EofResult)
        for message in coordinator.output_queue.sent_objects
    )
    assert not any(
        isinstance(message, EofResult)
        for message in coordinator.next_step_queue.sent_objects
    )

    coordinator._process_control_message(done_events[2])
    assert sum(
        isinstance(message, EofResult)
        for message in coordinator.output_queue.sent_objects
    ) == 1
    assert sum(
        isinstance(message, EofResult)
        for message in coordinator.next_step_queue.sent_objects
    ) == 1

    for replica in replicas[1:]:
        for done_event in done_events:
            replica._process_control_message(done_event)
        assert not any(
            isinstance(message, EofResult)
            for message in replica.output_queue.sent_objects
        )
        assert not any(
            isinstance(message, EofResult)
            for message in replica.next_step_queue.sent_objects
        )

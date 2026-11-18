"""

Year Filter Unit Tests

Este worker se encarga de resolver la consulta 1:
- Url y fecha de modificación para artículos escritos en inglés hasta 2020 inclusive.

Además, reenvia los artículos y eof a la siguiente etapa de pipeline.

Funcionamiento esperado:
- Recibe structs de tipo Article y EofResult y los reenvia tal cual.
- Si recibe un archivo con año <= 2020 debe enviar a la cola de salida un struct Before2020En con url y fecha de modificación.
- Si recibe un archivo con año > 2020 o idioma distinto de inglés, no debe enviar nada a la cola de salida.
- Agrupa los resultados de Gateway hasta el límite del batch y vacía el remanente antes del EOF.

"""


import pytest
from utils.fakes import FakeAckHandler, FakeQueue

from common.protocol.partial_results import (
    Article,
    BatchResult,
    Before2020En,
    EofResult,
)
from common.utils.eof_token import EofTokenBarrier
from workers.year_filter.src.main import YearFilter


def build_year_filter():
    year_filter = YearFilter.__new__(YearFilter)
    year_filter.output_queue = FakeQueue()
    year_filter.next_step_queue = FakeQueue()
    year_filter.input_queue = FakeQueue()
    year_filter.eof_barrier = EofTokenBarrier(0, 1, 1, year_filter.input_queue)
    year_filter.output_batches = {}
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

    assert year_filter.output_queue.sent_objects == []  # type: ignore
    assert len(year_filter.next_step_queue.sent_objects) == 1  # type: ignore
    assert isinstance(year_filter.next_step_queue.sent_objects[0], Article)  # type: ignore
    assert ack_handler.acked
    assert not ack_handler.nacked

    year_filter.process_data_message(
        EofResult("client_1").to_tlv(),
        ack_handler.ack,
        ack_handler.nack,
    )
    output = year_filter.output_queue.sent_objects  # type: ignore
    assert isinstance(output[0], BatchResult)
    assert len(output[0].results) == 1
    assert isinstance(output[0].results[0], Before2020En)
    assert isinstance(output[1], EofResult)


def test_year_filter_flushes_full_output_batch(monkeypatch):
    monkeypatch.setattr("workers.year_filter.src.main.BATCH_SIZE", 2)
    year_filter = build_year_filter()

    for _ in range(2):
        year_filter.process_data_message(
            article_bytes(),
            ack=lambda: None,
            nack=lambda: None,
        )

    output = year_filter.output_queue.sent_objects  # type: ignore
    assert len(output) == 1
    assert isinstance(output[0], BatchResult)
    assert len(output[0].results) == 2


def test_eof_token_flushes_replica_batch_before_eof():
    year_filter = build_year_filter()
    year_filter._send_output_data(
        Before2020En("client_1", "https://example.com/article", "2019-05-10")
    )
    ack_handler = FakeAckHandler()

    year_filter.process_data_message(
        EofResult("client_1").to_tlv(),
        ack_handler.ack,
        ack_handler.nack,
    )

    output = year_filter.output_queue.sent_objects  # type: ignore
    assert isinstance(output[0], BatchResult)
    assert isinstance(output[0].results[0], Before2020En)
    assert isinstance(output[1], EofResult)
    assert ack_handler.acked
    assert not ack_handler.nacked


def test_eof_token_is_republished_until_every_replica_saw_it():
    year_filter = build_year_filter()
    year_filter.eof_barrier = EofTokenBarrier(1, 3, 1, year_filter.input_queue)
    ack_handler = FakeAckHandler()

    year_filter.process_data_message(
        EofResult("client_1", seen=[0]).to_tlv(),
        ack_handler.ack,
        ack_handler.nack,
    )

    [token] = year_filter.input_queue.sent_objects  # type: ignore
    assert token.seen == {0, 1}
    downstream_eof = year_filter.next_step_queue.sent_objects[-1]  # type: ignore
    assert isinstance(downstream_eof, EofResult)
    assert downstream_eof.seen == set()
    assert ack_handler.acked


def test_already_seen_eof_token_is_not_forwarded_downstream():
    year_filter = build_year_filter()
    year_filter.eof_barrier = EofTokenBarrier(0, 2, 1, year_filter.input_queue)

    year_filter.process_data_message(
        EofResult("client_1", seen=[0]).to_tlv(), lambda: None, lambda: None
    )

    assert year_filter.output_queue.sent_objects == []  # type: ignore
    assert year_filter.next_step_queue.sent_objects == []  # type: ignore
    assert len(year_filter.input_queue.sent_objects) == 1  # type: ignore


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
    """Test that an invalid date is handled without raising an exception but sending ack to avoid infinite loops."""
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
    assert ack_handler.acked
    assert not ack_handler.nacked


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




class ConsumingFakeQueue(FakeQueue):
    """Fake cuyo loop de consumo corre los callbacks agendados hasta que lo frenan."""

    def __init__(self, close_error=None):
        super().__init__()
        self.consuming = False
        self.closed = False
        self.close_error = close_error

    def start_consuming(self, callback):
        self.consuming = True
        while self.consuming and self._callbacks:
            self._callbacks.pop(0)()

    def stop_consuming(self):
        self.consuming = False

    def close(self):
        self.closed = True
        if self.close_error is not None:
            raise self.close_error


def test_sigterm_stops_consumer_and_closes_every_queue():
    queues = [ConsumingFakeQueue() for _ in range(3)]
    worker = YearFilter(*queues)

    worker.handle_sigterm(15, None)
    worker.start()

    assert not worker.input_queue.consuming
    assert all(q.closed for q in queues)


def test_close_failure_does_not_prevent_other_queues_from_closing():
    queues = [
        ConsumingFakeQueue(),
        ConsumingFakeQueue(close_error=RuntimeError("output close failed")),
        ConsumingFakeQueue(),
    ]
    worker = YearFilter(*queues)

    worker.handle_sigterm(15, None)
    worker.start()

    assert all(q.closed for q in queues)

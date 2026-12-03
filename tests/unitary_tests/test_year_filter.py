"""

Year Filter Unit Tests

Este worker se encarga de resolver la consulta 1:
- Url y fecha de modificación para artículos escritos en inglés hasta 2020 inclusive.

Además, reenvia los artículos y eof a la siguiente etapa de pipeline.

Funcionamiento esperado:
- Recibe structs de tipo Article y EofResult y los reenvia tal cual.
- Si recibe un archivo con año <= 2020 debe enviar a la cola de salida un struct Before2020En con url y fecha de modificación.
- Si recibe un archivo con año > 2020 o idioma distinto de inglés, no agrega nada a la cola de salida.
- Por cada batch de entrada emite exactamente un batch por salida, aunque quede vacío, para que el receptor cuente.
- El EOF se reenvía apenas llega, con el total de batches, sin esperar a las otras réplicas.

"""


import pytest
from utils.fakes import FakeAckHandler, FakeQueue

from common.protocol.partial_results import (
    Article,
    BatchResult,
    Before2020En,
    ClientAborted,
    EofResult,
    SHARED_EMITTER_ID,
)
from workers.year_filter.src.main import YearFilter


def build_year_filter():
    year_filter = YearFilter.__new__(YearFilter)
    year_filter.output_queue = FakeQueue()
    year_filter.next_step_queue = FakeQueue()
    year_filter.input_queue = FakeQueue()
    return year_filter


def results_of(queue):
    """Contenido de cada batch enviado (los vacíos quedan como [])."""
    return [m.results for m in queue.sent_objects if isinstance(m, BatchResult)]


def article_bytes(language="en", date_modified="2019-05-10"):
    article =  Article(
        client="client_1",
        url="https://example.com/article",
        date_created="2019-05-10",
        date_modified=date_modified,
        in_language=language,
        name="Article",
        abstract="Abstract",
    )
    return BatchResult("client_1", [article], "test/0").to_tlv()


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

    output = year_filter.output_queue.sent_objects  # type: ignore
    assert len(output) == 1
    assert isinstance(output[0], BatchResult)
    assert len(output[0].results) == 1
    assert isinstance(output[0].results[0], Before2020En)

    assert len(year_filter.next_step_queue.sent_objects) == 1  # type: ignore
    assert isinstance(year_filter.next_step_queue.sent_objects[0], BatchResult)
    assert isinstance(year_filter.next_step_queue.sent_objects[0].results[0], Article)
    assert ack_handler.acked
    assert not ack_handler.nacked

    year_filter.process_data_message(
        EofResult("client_1").to_tlv(),
        ack_handler.ack,
        ack_handler.nack,
    )
    output = year_filter.output_queue.sent_objects  # type: ignore
    assert isinstance(output[1], EofResult)


def test_input_batch_of_articles_emits_one_output_batch():
    """Un batch de entrada produce un batch de salida inmediato (1-in -> 1-out)."""
    year_filter = build_year_filter()
    articles = [
        Article(
            client="client_1",
            url=f"https://example.com/{i}",
            date_created="2019-05-10",
            date_modified="2019-05-10",
            in_language="en",
            name="Article",
            abstract="Abstract",
        )
        for i in range(2)
    ]

    year_filter.process_data_message(
        BatchResult("client_1", articles, "test/0").to_tlv(),
        ack=lambda: None,
        nack=lambda: None,
    )

    output = year_filter.output_queue.sent_objects  # type: ignore
    assert len(output) == 1
    assert isinstance(output[0], BatchResult)
    assert len(output[0].results) == 2


def test_eof_is_forwarded_with_the_total_and_never_republished():
    """Sin token: la réplica que toma el EOF lo reenvía con el total y no lo
    vuelve a encolar, aunque se reentregue."""
    year_filter = build_year_filter()
    eof = EofResult("client_1", emitter_id=SHARED_EMITTER_ID, emitted=5).to_tlv()

    year_filter.process_data_message(eof, lambda: None, lambda: None)
    year_filter.process_data_message(eof, lambda: None, lambda: None)

    assert year_filter.input_queue.sent_objects == []  # type: ignore
    for queue in (year_filter.output_queue, year_filter.next_step_queue):
        for sent in queue.sent_objects:  # type: ignore
            assert isinstance(sent, EofResult)
            assert sent.emitter_id == SHARED_EMITTER_ID
            assert sent.emitted == 5
            assert sent.stage == "year_filter"


def test_abort_is_forwarded_and_never_republished():
    year_filter = build_year_filter()
    abort = ClientAborted("client_1").to_tlv()

    year_filter.process_data_message(abort, lambda: None, lambda: None)
    year_filter.process_data_message(abort, lambda: None, lambda: None)

    assert year_filter.input_queue.sent_objects == []  # type: ignore
    assert all(isinstance(m, ClientAborted) for m in year_filter.next_step_queue.sent_objects)  # type: ignore
    assert len(year_filter.next_step_queue.sent_objects) == 2  # type: ignore


def test_article_from_2021_is_only_emitted_to_next_step_queue():
    """Test that an article from 2021 is only emitted to the next step queue."""
    year_filter = build_year_filter()
    ack_handler = FakeAckHandler()

    year_filter.process_data_message(
        article_bytes(date_modified="2021-01-01"),
        ack_handler.ack,
        ack_handler.nack,
    )

    assert results_of(year_filter.output_queue) == [[]]  # batch vacío, se cuenta igual
    assert len(year_filter.next_step_queue.sent_objects) == 1  # type: ignore
    assert isinstance(year_filter.next_step_queue.sent_objects[0], BatchResult)
    assert isinstance(year_filter.next_step_queue.sent_objects[0].results[0], Article)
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

    assert results_of(year_filter.output_queue) == [[]]  # batch vacío, se cuenta igual
    assert len(year_filter.next_step_queue.sent_objects) == 1  # type: ignore
    assert isinstance(year_filter.next_step_queue.sent_objects[0], BatchResult)
    assert isinstance(year_filter.next_step_queue.sent_objects[0].results[0], Article)
    assert ack_handler.acked
    assert not ack_handler.nacked


def test_eof_is_forwarded_to_both_queues():
    """Test that an EOF message is forwarded to both queues."""
    year_filter = build_year_filter()
    ack_handler = FakeAckHandler()
    eof = EofResult("client_1", emitter_id=SHARED_EMITTER_ID, emitted=1).to_tlv()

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

    # El artículo se descarta, pero cada salida recibe su batch (vacío).
    assert results_of(year_filter.output_queue) == [[]]
    assert results_of(year_filter.next_step_queue) == [[]]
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
    assert ack_handler.acked
    assert not ack_handler.nacked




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

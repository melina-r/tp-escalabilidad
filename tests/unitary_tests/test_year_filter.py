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

import queue
import threading

import pytest
from utils.fakes import FakeAckHandler, FakeQueue

from common.protocol.partial_results import (
    Article,
    BatchResult,
    Before2020En,
    EofResult,
)
from workers.year_filter.src.main import YearFilter
import workers.year_filter.src.main as year_filter_module


def build_year_filter():
    year_filter = YearFilter.__new__(YearFilter)
    year_filter.output_queue = FakeQueue()
    year_filter.next_step_queue = FakeQueue()
    year_filter.control_output_exchange = FakeQueue()
    year_filter.control_input_exchange = None
    year_filter._data_thread_id = None
    year_filter.output_batches = {}
    year_filter._eof_seen_clients = set()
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


def test_control_eof_flushes_replica_batch_before_eof():
    year_filter = build_year_filter()
    year_filter._send_output_data(
        Before2020En("client_1", "https://example.com/article", "2019-05-10")
    )
    ack_handler = FakeAckHandler()

    year_filter.process_control_messsage(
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


class ThreadAwareFake(FakeQueue):
    def __init__(
        self,
        name,
        emit_control_eof=False,
        close_error=None,
        consume_error=None,
    ):
        super().__init__()
        self.name = name
        self.created_thread = threading.get_ident()
        self.consumer_thread = None
        self.closed_thread = None
        self.emit_control_eof = emit_control_eof
        self.close_error = close_error
        self.consume_error = consume_error
        self._callbacks = queue.Queue()
        self._stopped = threading.Event()
        self.consumer_started = threading.Event()
        self.ack_thread = None
        self.nack_thread = None
        self.processed_events = 0
        self.scheduled_delays = []

    def add_callback_threadsafe(self, callback):
        self._callbacks.put(callback)

    def call_later(self, delay, callback):
        self.scheduled_delays.append(delay)
        return None

    def process_data_events(self):
        assert threading.get_ident() == self.created_thread
        self.processed_events += 1

    def start_consuming(self, callback):
        self.consumer_thread = threading.get_ident()
        self.consumer_started.set()
        if self.emit_control_eof:
            def ack():
                self.ack_thread = threading.get_ident()

            def nack():
                self.nack_thread = threading.get_ident()

            callback(EofResult("client_1").to_tlv(), ack, nack)

        while not self._stopped.is_set():
            try:
                scheduled = self._callbacks.get(timeout=0.01)
            except queue.Empty:
                continue
            scheduled()
        if self.consume_error is not None:
            raise self.consume_error

    def stop_consuming(self):
        if threading.get_ident() == self.consumer_thread:
            self._stopped.set()
        else:
            self.add_callback_threadsafe(self._stopped.set)

    def close(self):
        self.closed_thread = threading.get_ident()
        if self.close_error is not None:
            raise self.close_error


def _start_threaded_year_filter(worker_ready, start_result):
    worker = YearFilter()
    worker_ready["worker"] = worker
    worker_ready["event"].set()
    try:
        worker.start()
    except Exception as error:
        start_result["error"] = error


def _patch_threaded_middleware(monkeypatch, control_close_error=None):
    created = {}
    exchange_count = 0

    def create_queue(host, queue_name):
        fake = ThreadAwareFake(
            queue_name,
        )
        created[queue_name] = fake
        return fake

    def create_exchange(host, exchange_name, routing_keys):
        nonlocal exchange_count
        is_control_input = exchange_count > 0
        exchange_count += 1
        fake = ThreadAwareFake(
            "control input exchange" if is_control_input else "control output exchange",
            emit_control_eof=is_control_input,
            close_error=control_close_error if is_control_input else None,
        )
        created[fake.name] = fake
        return fake

    monkeypatch.setattr(year_filter_module, "MessageMiddlewareQueueRabbitMQ", create_queue)
    monkeypatch.setattr(
        year_filter_module,
        "MessageMiddlewareExchangeRabbitMQ",
        create_exchange,
    )
    return created


def _start_year_filter_in_thread():
    ready = {"event": threading.Event()}
    start_result = {}
    thread = threading.Thread(
        target=_start_threaded_year_filter,
        args=(ready, start_result),
    )
    thread.start()
    assert ready["event"].wait(timeout=2)
    worker = ready["worker"]
    assert worker.input_queue.consumer_started.wait(timeout=2)
    assert worker.control_input_exchange.consumer_started.wait(timeout=2)
    return worker, thread, start_result


def test_stop_while_consuming_closes_connections_on_their_owner_threads(monkeypatch):
    created = _patch_threaded_middleware(monkeypatch)
    worker, start_thread, start_result = _start_year_filter_in_thread()

    worker.stop()
    worker.stop()
    start_thread.join(timeout=2)

    assert not start_thread.is_alive()
    assert "error" not in start_result
    for name in ("year_filter_input", "year_filter_output", "next_step_queue",
                 "control output exchange"):
        connection = created[name]
        assert connection.closed_thread == connection.created_thread
        assert connection.consumer_thread in (None, connection.created_thread)
    control_input = created["control input exchange"]
    assert control_input.created_thread == control_input.consumer_thread
    assert control_input.closed_thread == control_input.created_thread


def test_publisher_connections_are_periodically_serviced_for_heartbeats():
    worker = YearFilter.__new__(YearFilter)
    worker._shutdown_event = threading.Event()
    worker.input_queue = ThreadAwareFake("input queue")
    worker.output_queue = ThreadAwareFake("output queue")
    worker.control_output_exchange = ThreadAwareFake("control output exchange")
    worker.next_step_queue = ThreadAwareFake("next-step queue")

    worker._service_publisher_connections()

    assert worker.output_queue.processed_events == 1
    assert worker.control_output_exchange.processed_events == 1
    assert worker.next_step_queue.processed_events == 1
    assert worker.input_queue.scheduled_delays == [1.0]


def test_control_eof_is_published_and_acknowledged_on_connection_owner_threads(
    monkeypatch,
):
    created = _patch_threaded_middleware(monkeypatch)
    worker, start_thread, start_result = _start_year_filter_in_thread()

    control_input = created["control input exchange"]
    for _ in range(100):
        if control_input.ack_thread is not None:
            break
        threading.Event().wait(0.01)

    assert control_input.ack_thread == control_input.consumer_thread
    assert len(worker.output_queue.sent_objects) == 1
    assert isinstance(worker.output_queue.sent_objects[0], EofResult)

    worker.stop()
    start_thread.join(timeout=2)
    assert not start_thread.is_alive()
    assert "error" not in start_result


def test_close_failure_does_not_prevent_other_resources_from_closing(monkeypatch):
    created = _patch_threaded_middleware(
        monkeypatch,
        control_close_error=RuntimeError("control close failed"),
    )
    worker, start_thread, start_result = _start_year_filter_in_thread()

    stop_error = None
    try:
        worker.stop()
    except RuntimeError as error:
        stop_error = error
    start_thread.join(timeout=2)

    assert not start_thread.is_alive()
    cleanup_error = start_result.get("error", stop_error)
    assert str(cleanup_error) == "control close failed"
    assert created["year_filter_input"].closed_thread is not None
    assert created["year_filter_output"].closed_thread is not None
    assert created["next_step_queue"].closed_thread is not None
    assert created["control output exchange"].closed_thread is not None


def test_close_failure_does_not_mask_data_consumer_error(monkeypatch):
    _patch_threaded_middleware(
        monkeypatch,
        control_close_error=RuntimeError("control close failed"),
    )
    worker, start_thread, start_result = _start_year_filter_in_thread()
    worker.input_queue.consume_error = ValueError("processing failed")

    try:
        worker.stop()
    except RuntimeError:
        pass
    start_thread.join(timeout=2)

    assert not start_thread.is_alive()
    assert isinstance(start_result.get("error"), Exception)
    assert str(start_result["error"]) == "processing failed"


def test_stop_during_control_connection_initialization_is_not_lost(monkeypatch):
    control_creation_entered = threading.Event()
    release_control_creation = threading.Event()
    created = {}
    exchange_count = 0

    def create_queue(host, queue_name):
        fake = ThreadAwareFake(queue_name)
        created[queue_name] = fake
        return fake

    def create_exchange(host, exchange_name, routing_keys):
        nonlocal exchange_count
        is_control_input = exchange_count > 0
        exchange_count += 1
        if is_control_input:
            control_creation_entered.set()
            assert release_control_creation.wait(timeout=2)
        name = "control input exchange" if is_control_input else "control output exchange"
        fake = ThreadAwareFake(name)
        created[name] = fake
        return fake

    monkeypatch.setattr(year_filter_module, "MessageMiddlewareQueueRabbitMQ", create_queue)
    monkeypatch.setattr(
        year_filter_module,
        "MessageMiddlewareExchangeRabbitMQ",
        create_exchange,
    )
    ready = {"event": threading.Event()}
    start_result = {}
    start_thread = threading.Thread(
        target=_start_threaded_year_filter,
        args=(ready, start_result),
    )
    start_thread.start()
    assert ready["event"].wait(timeout=2)
    worker = ready["worker"]
    assert control_creation_entered.wait(timeout=2)

    stop_thread = threading.Thread(target=worker.stop)
    stop_thread.start()
    release_control_creation.set()
    stop_thread.join(timeout=2)
    start_thread.join(timeout=2)

    assert not stop_thread.is_alive()
    assert not start_thread.is_alive()
    assert "error" not in start_result
    control_input = created["control input exchange"]
    assert control_input.consumer_thread is None
    assert control_input.closed_thread == control_input.created_thread


def test_stop_before_start_does_not_close_connections_from_another_thread(
    monkeypatch,
):
    created = _patch_threaded_middleware(monkeypatch)
    worker = YearFilter()
    errors = []

    def stop_from_non_owner():
        try:
            worker.stop()
        except Exception as error:
            errors.append(error)

    thread = threading.Thread(target=stop_from_non_owner)
    thread.start()
    thread.join(timeout=2)

    assert not thread.is_alive()
    assert isinstance(errors[0], RuntimeError)
    assert all(connection.closed_thread is None for connection in created.values())

    worker.stop()
    worker.stop()
    assert all(
        connection.closed_thread == connection.created_thread
        for connection in created.values()
    )

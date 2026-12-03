import importlib
import os
import socket
import sys
import threading
import uuid

import pytest

from common.protocol import partial_results
from common.protocol.partial_results import BatchResult, Before2020En, EofResult, Top20

ARTICLE_COLS = ["abstract", "date_created", "date_modified", "in_language", "name", "url"]


@pytest.fixture
def gateway(monkeypatch, tmp_path):
    for name in ("MOM_HOST", "INPUT_QUEUE", "OUTPUT_QUEUE"):
        monkeypatch.setenv(name, "x")
    monkeypatch.syspath_prepend("gateway/src")
    sys.modules.pop("gateway.src.main", None)
    main = importlib.import_module("gateway.src.main")
    monkeypatch.setattr(main, "QUERY_COUNT", 3)
    monkeypatch.setattr(main, "STATE_DIR", str(tmp_path / "state"))
    return main


CLIENT = str(uuid.uuid5(uuid.NAMESPACE_DNS, "c1"))


def _feeder(gateway, seen):
    acks = []

    def feed(message):
        gateway.consume_result(message, lambda: acks.append("ack"), seen)

    return acks, feed


def _known(gateway):
    """Un gateway que conoce al cliente y todavía no tiene su conexión."""
    seen = gateway.recover_clients()
    gateway._clients(seen, CLIENT)
    return (seen, *_feeder(gateway, seen))


def _crash(gateway, seen):
    """El gateway muere y vuelve: se pierde la memoria, queda el disco."""
    for client in seen.values():
        client.store.close()  # un proceso muerto suelta sus archivos
    return _known(gateway)


def _payloads(client):
    """Los batch ids que quedaron en el outbox (record id b/{stage}/{emitter}/{bid})."""
    return [i.split("/", 3)[3] for i, _ in client.store.iter_log() if not i.startswith("eof/")]


def _batch(batch_id, *items):
    return BatchResult(CLIENT, list(items), batch_id).to_tlv()


def _eof(stage, emitter_id):
    return EofResult(CLIENT, emitter_id=emitter_id, stage=stage).to_tlv()


def test_stage_roundtrips_in_eof():
    eof = EofResult.from_bytes(_eof("join", 1))
    assert (eof.stage, eof.emitter_id) == ("join", 1)
    assert EofResult.from_bytes(EofResult("c1", emitter_id=1).to_tlv()).stage is None


def test_duplicates_are_logged_once_and_acked(gateway):
    seen, acks, feed = _known(gateway)
    for message in (_batch("join_0/0", Top20(CLIENT, "hotel", 3)), _eof("year_filter", 0)):
        feed(message)
        feed(message)
    assert _payloads(seen[CLIENT]) == ["join_0/0"]
    assert len(seen[CLIENT].eofs) == 1 and len(acks) == 4


def test_same_emitter_id_in_different_stages_counts_separately(gateway):
    seen, _, feed = _known(gateway)
    feed(_eof("year_filter", 0))
    feed(_eof("mean_aggregation", 0))
    feed(_eof("mean_aggregation", 0))
    assert not seen[CLIENT].complete()
    feed(_eof("join", 0))
    assert seen[CLIENT].complete()


def test_dedup_survives_a_gateway_restart(gateway):
    seen, _, feed = _known(gateway)
    batch = _batch("join_0/0", Top20(CLIENT, "hotel", 3))
    feed(batch)
    feed(_eof("year_filter", 0))

    seen, _, feed = _crash(gateway, seen)
    feed(batch)
    feed(_eof("year_filter", 0))
    assert _payloads(seen[CLIENT]) == ["join_0/0"] and len(seen[CLIENT].eofs) == 1
    feed(_eof("mean_aggregation", 0))
    feed(_eof("join", 0))
    assert seen[CLIENT].complete()


def test_results_for_unknown_client_create_no_state(gateway):
    seen = gateway.recover_clients()
    acks, feed = _feeder(gateway, seen)
    feed(_batch("join_0/0", Top20(CLIENT, "hotel", 3)))
    feed(_eof("join", 0))
    assert gateway.recover_clients() == {} and acks == ["ack", "ack"]


@pytest.mark.parametrize("message", [
    b"", b"basura",
    Top20(CLIENT, "hotel", 3).to_tlv(),                      # sin batch_id
    BatchResult(CLIENT, [Top20(CLIENT, "h", 1)], "eof/x").to_tlv(),
])
def test_invalid_results_are_acked_and_dropped(gateway, message):
    seen, acks, feed = _known(gateway)
    feed(message)
    assert acks == ["ack"] and seen[CLIENT].records() == 0


def test_disk_error_is_not_acked(gateway, monkeypatch):
    seen, acks, feed = _known(gateway)

    def fail(*args):
        raise OSError("disk full")

    monkeypatch.setattr(seen[CLIENT].store, "log", fail)
    with pytest.raises(OSError):
        feed(_eof("join", 0))
    assert acks == []


@pytest.fixture
def pair():
    client, server = socket.socketpair()
    try:
        yield client, server
    finally:
        client.close()
        server.close()


def _open(gateway, pair, seen, sessions=None, received=0, done=False):
    client, server = pair
    sessions = {} if sessions is None else sessions
    client.settimeout(5)
    gateway.ext.send_msg(client, gateway.ext.MsgType.HELLO, CLIENT, received, done)
    opened = gateway.open_session(server, sessions, seen)
    assert gateway.ext.recv_msg(client) == (
        gateway.ext.MsgType.HELLO_ACK, (CLIENT, gateway.BATCH_SIZE)
    )
    return opened


def _feed_three_batches(feed):
    for i in range(3):
        feed(_batch(f"join_0/{i}", Top20(CLIENT, f"w{i}", i)))


def _feed_eofs(feed):
    for stage in ("year_filter", "mean_aggregation", "join"):
        feed(_eof(stage, 0))


def _read_words(gateway, client):
    words = []
    while True:
        msg_type, body = gateway.ext.recv_msg(client)
        if msg_type == gateway.ext.MsgType.END_OF_RECORDS:
            return words
        words += [fields[0] for _, fields in body]


def test_results_arrived_while_disconnected_are_sent_on_connect(gateway, pair):
    seen, _, feed = _known(gateway)
    _feed_three_batches(feed)
    seen, _, feed = _crash(gateway, seen)
    assert _open(gateway, pair, seen) == CLIENT
    _feed_eofs(feed)
    assert _read_words(gateway, pair[0]) == ["w0", "w1", "w2"]
    # Sin confirmación del cliente, el estado sigue.
    assert os.path.isdir(os.path.join(gateway.STATE_DIR, CLIENT))


def test_reconnection_resumes_where_the_client_says(gateway, pair):
    seen, _, feed = _known(gateway)
    feed(_eof("year_filter", 0))  # un EOF intercalado no cuenta como batch
    _feed_three_batches(feed)
    _open(gateway, pair, seen, received=2)
    _feed_eofs(feed)
    assert _read_words(gateway, pair[0]) == ["w2"]


def test_reconnection_replaces_the_previous_session(gateway, pair):
    seen, _, feed = _known(gateway)
    sessions = {}
    _open(gateway, pair, seen, sessions)
    first = sessions[CLIENT]
    other = socket.socketpair()
    try:
        _open(gateway, other, seen, sessions)
        assert pair[0].recv(1) == b""  # la vieja se cerró
        assert first["closed"] and sessions[CLIENT] is not first
        _feed_three_batches(feed)
        _feed_eofs(feed)
        assert _read_words(gateway, other[0]) == ["w0", "w1", "w2"]
    finally:
        for sock in other:
            sock.close()


def test_done_forgets_the_client_and_can_be_repeated(gateway, pair):
    seen, _, feed = _known(gateway)
    _feed_eofs(feed)
    assert _open(gateway, pair, seen, done=True) is None
    assert seen == {} and gateway.recover_clients() == {}

    other = socket.socketpair()
    try:
        assert _open(gateway, other, seen, done=True) is None
        assert gateway.recover_clients() == {}
    finally:
        for sock in other:
            sock.close()


def test_client_ahead_of_the_gateway_is_rejected(gateway, pair):
    client, server = pair
    gateway.ext.send_msg(client, gateway.ext.MsgType.HELLO, CLIENT, 1)
    with pytest.raises(ValueError):
        gateway.open_session(server, {}, gateway.recover_clients())


def test_handshake_rejects_non_uuid_and_non_hello(gateway, pair):
    client, server = pair
    gateway.ext.send_msg(client, gateway.ext.MsgType.HELLO, "not-a-uuid")
    with pytest.raises(ValueError):
        gateway.handshake(server)

    gateway.ext.send_msg(client, gateway.ext.MsgType.ACK)
    with pytest.raises(ValueError):
        gateway.handshake(server)


def test_each_client_message_is_one_batch_with_the_clients_seq(gateway, pair, monkeypatch):
    client, server = pair
    published = []

    class FakeQueue:
        def __init__(self, host, name):
            pass

        def send(self, data):
            published.append(data)

        def close(self):
            pass

    monkeypatch.setattr(gateway, "MessageMiddlewareQueueRabbitMQ", FakeQueue)
    monkeypatch.setattr(gateway.signal, "signal", lambda *args: None)
    ext = gateway.ext
    article = list(zip(ARTICLE_COLS, ["abs", "2019-01-01", "2020-06-11", "en", "n", "http://a"]))
    # seq 7 a propósito: el id sale del cliente, no de un contador del gateway.
    ext.send_msg(client, ext.MsgType.ARTICLE_BATCH, 7, [article, article])
    ext.send_msg(client, ext.MsgType.END_OF_UPLOAD, 8)

    gateway.handle_client_request(server, "c1")

    batch, eof = (partial_results.from_bytes(m) for m in published)
    assert (batch.batch_id, len(batch.results)) == ("gateway/7", 2)
    assert isinstance(eof, EofResult)
    # El EOF lleva el total que informa el cliente: cada etapa cuenta contra eso.
    assert (eof.emitter_id, eof.emitted) == (partial_results.SHARED_EMITTER_ID, 8)
    assert [ext.recv_msg(client) for _ in range(2)] == [(ext.MsgType.ACK, None)] * 2


@pytest.fixture
def aborts(gateway, monkeypatch):
    """Timers que se disparan a mano y cola que registra los aborts publicados."""
    class Aborts:
        fail = False

        def run(self):
            pending, self.timers = self.timers, []
            for function, args in pending:
                function(*args)

    aborts = Aborts()
    aborts.published = []
    aborts.timers = []

    class FakeQueue:
        def __init__(self, host, name):
            pass

        def send(self, data):
            if aborts.fail:
                raise OSError("rabbit caído")
            aborts.published.append(partial_results.from_bytes(data).client)

        def close(self):
            pass

    monkeypatch.setattr(gateway, "MessageMiddlewareQueueRabbitMQ", FakeQueue)
    monkeypatch.setattr(
        gateway, "_start_timer", lambda delay, f, *args: aborts.timers.append((f, args))
    )
    monkeypatch.setattr(gateway.signal, "signal", lambda *args: None)
    return aborts


def _lose(gateway, seen, sessions, session=None):
    client = seen[CLIENT]
    gateway.on_connection_lost(CLIENT, client, session or client.session, sessions, seen)


def _marker(gateway):
    with open(gateway._aborted_path(CLIENT), "rb") as file:
        return file.read()


def test_abort_after_grace_and_late_hello_is_rejected(gateway, pair, aborts):
    seen, _, feed = _known(gateway)
    sessions = {}
    _feed_three_batches(feed)
    _open(gateway, pair, seen, sessions, received=3)
    _lose(gateway, seen, sessions)
    assert aborts.published == [] and CLIENT in seen  # todavía en grace
    aborts.run()
    assert aborts.published == [CLIENT] and seen == {} and sessions == {}
    assert os.listdir(os.path.dirname(gateway._aborted_path(CLIENT))) == [gateway.ABORTED_FILE]
    assert _marker(gateway) == gateway.ABORT_DONE
    # Ni un reinicio lo revive.
    assert gateway.recover_clients() == {}
    gateway.resume_aborts({}, {})
    assert aborts.timers == []

    client, server = socket.socketpair()
    with client, server:
        gateway.ext.send_msg(client, gateway.ext.MsgType.HELLO, CLIENT)
        assert gateway.open_session(server, {}, seen) is None
        assert gateway.ext.recv_msg(client)[0] == gateway.ext.MsgType.ABORTED


@pytest.mark.parametrize("lost_first", [True, False])
def test_hello_within_grace_prevents_abort(gateway, pair, aborts, lost_first):
    seen, _, _ = _known(gateway)
    sessions = {}
    _open(gateway, pair, seen, sessions)
    old = seen[CLIENT].session
    if lost_first:
        _lose(gateway, seen, sessions)
    other = socket.socketpair()
    try:
        _open(gateway, other, seen, sessions)
        if not lost_first:
            _lose(gateway, seen, sessions, old)  # aviso atrasado de la sesión vieja
        aborts.run()
        assert aborts.published == [] and CLIENT in seen
    finally:
        for sock in other:
            sock.close()


def test_client_lost_after_uploading_is_aborted(gateway, pair, aborts):
    seen, _, _ = _known(gateway)
    sessions = {}
    _open(gateway, pair, seen, sessions)
    lost_args = (CLIENT, seen[CLIENT], seen[CLIENT].session, sessions, seen)
    watcher = threading.Thread(target=gateway.watch_session, args=(lost_args,), daemon=True)
    watcher.start()
    watcher.join(0.1)
    assert watcher.is_alive() and aborts.timers == []  # sigue conectado
    pair[0].close()
    watcher.join(5)
    aborts.run()
    assert aborts.published == [CLIENT] and seen == {}


def test_done_within_grace_is_not_aborted(gateway, pair, aborts):
    seen, _, feed = _known(gateway)
    _feed_eofs(feed)
    _open(gateway, pair, seen)
    assert _read_words(gateway, pair[0]) == []
    _lose(gateway, seen, {})
    other = socket.socketpair()
    try:
        assert _open(gateway, other, seen, done=True) is None
    finally:
        for sock in other:
            sock.close()
    aborts.run()
    assert aborts.published == [] and os.listdir(gateway.STATE_DIR) == []


def test_done_after_abort_is_acked(gateway, pair, aborts):
    seen, _, _ = _known(gateway)
    gateway.resume_aborts({}, seen)
    aborts.run()
    assert _open(gateway, pair, seen, done=True) is None
    assert _marker(gateway) == gateway.ABORT_DONE


def test_failed_publish_keeps_state_and_is_retried(gateway, pair, aborts):
    seen, _, _ = _known(gateway)
    _open(gateway, pair, seen)
    _lose(gateway, seen, {})
    aborts.fail = True
    aborts.run()
    assert CLIENT in seen and _marker(gateway) == gateway.ABORT_PENDING
    aborts.fail = False
    aborts.run()
    assert aborts.published == [CLIENT] and seen == {}


def test_crash_before_publishing_the_abort_is_resumed(gateway, pair, aborts):
    seen, _, _ = _known(gateway)  # sin resultados
    _open(gateway, pair, seen)
    _lose(gateway, seen, {})
    aborts.fail = True
    aborts.run()
    seen[CLIENT].store.close()
    aborts.timers, aborts.fail = [], False

    seen = gateway.recover_clients()
    gateway.resume_aborts({}, seen)
    aborts.run()
    assert aborts.published == [CLIENT] and _marker(gateway) == gateway.ABORT_DONE


def test_recovered_client_gets_grace(gateway, aborts):
    seen, _, _ = _known(gateway)
    gateway.resume_aborts({}, seen)
    aborts.run()
    assert aborts.published == [CLIENT] and seen == {}


def test_request_reports_whether_the_upload_was_cut(gateway, pair, aborts):
    client, server = pair
    ext = gateway.ext
    client.close()
    assert gateway.handle_client_request(server, CLIENT) is True

    client, server = socket.socketpair()
    with client:
        gateway.MessageMiddlewareQueueRabbitMQ.send = lambda self, data: None
        ext.send_msg(client, ext.MsgType.END_OF_UPLOAD, 0)
        assert gateway.handle_client_request(server, CLIENT) is False

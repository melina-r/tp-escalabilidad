import importlib
import socket
import sys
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


class FakeSocket:
    def close(self):
        pass


def _setup(gateway, monkeypatch):
    sent = []
    monkeypatch.setattr(
        gateway.ext, "send_msg", lambda sock, msg_type, body=None: sent.append((msg_type, body))
    )
    sessions = {"c1": {"socket": FakeSocket(), "handler": gateway.MessageHandler("c1")}}
    seen = {}
    acks = []

    def feed(message):
        gateway.consume_result(message, lambda: acks.append("ack"), lambda: acks.append("nack"), sessions, seen)

    return sent, sessions, acks, feed


def _batch(batch_id, *items):
    return BatchResult("c1", list(items), batch_id).to_tlv()


def _eof(stage, emitter_id):
    return EofResult("c1", emitter_id=emitter_id, stage=stage).to_tlv()


def test_stage_roundtrips_in_eof():
    eof = EofResult.from_bytes(_eof("join", 1))
    assert (eof.stage, eof.emitter_id) == ("join", 1)
    assert EofResult.from_bytes(EofResult("c1", emitter_id=1).to_tlv()).stage is None


def test_duplicate_batch_reaches_client_once(gateway, monkeypatch):
    sent, _, acks, feed = _setup(gateway, monkeypatch)
    msg = _batch("join_0/0", Top20("c1", "hotel", 3))
    feed(msg)
    feed(msg)
    assert len(sent) == 1 and acks == ["ack", "ack"]


def test_duplicate_eof_does_not_end_the_client(gateway, monkeypatch):
    sent, sessions, _, feed = _setup(gateway, monkeypatch)
    for _ in range(3):
        feed(_eof("year_filter", 0))
    assert sent == [] and "c1" in sessions


def test_same_emitter_id_in_different_stages_counts_separately(gateway, monkeypatch):
    sent, sessions, _, feed = _setup(gateway, monkeypatch)
    feed(_eof("year_filter", 0))
    feed(_eof("mean_aggregation", 0))
    feed(_eof("mean_aggregation", 0))  # duplicado
    assert sent == [] and "c1" in sessions
    feed(_eof("join", 0))
    assert [t for t, _ in sent] == [gateway.ext.MsgType.END_OF_RECORDS]
    assert "c1" not in sessions


def test_batches_and_eofs_end_to_end_once(gateway, monkeypatch):
    sent, sessions, _, feed = _setup(gateway, monkeypatch)
    batch = _batch("gateway/0.0", Before2020En("c1", "http://a", "2019-01-01"))
    for msg in (batch, _eof("year_filter", 0), batch, _eof("year_filter", 0),
                _eof("mean_aggregation", 0), _eof("join", 0), _eof("join", 0)):
        feed(msg)
    types = [t for t, _ in sent]
    assert types == [gateway.ext.MsgType.RESULT_BATCH, gateway.ext.MsgType.END_OF_RECORDS]
    assert "c1" not in sessions


def _restart(gateway, monkeypatch):
    """Simula un gateway nuevo: sesión de c1 sin resultados vistos en memoria,
    ledgers reabiertos desde STATE_DIR."""
    sent = []
    monkeypatch.setattr(
        gateway.ext, "send_msg", lambda sock, msg_type, body=None: sent.append((msg_type, body))
    )
    sessions = {"c1": {"socket": FakeSocket(), "handler": gateway.MessageHandler("c1")}}
    seen = gateway.recover_ledgers()
    acks = []
    return sent, sessions, seen, lambda m: gateway.consume_result(
        m, lambda: acks.append("ack"), lambda: acks.append("nack"), sessions, seen
    )


def test_dedup_survives_a_gateway_restart(gateway, monkeypatch):
    sent, _, seen, feed = _restart(gateway, monkeypatch)
    batch = _batch("join_0/0", Top20("c1", "hotel", 3))
    feed(batch)
    feed(_eof("year_filter", 0))
    feed(_eof("year_filter", 0))
    assert len(sent) == 1 and len(seen["c1"].eofs) == 1

    sent, sessions, seen, feed = _restart(gateway, monkeypatch)  # el gateway cae y vuelve
    feed(batch)                      # redelivery: no se reenvía
    feed(_eof("year_filter", 0))     # redelivery: no cuenta de nuevo
    assert sent == [] and len(seen["c1"].eofs) == 1

    feed(_eof("mean_aggregation", 0))
    feed(_eof("join", 0))            # los 3 EOFs sumaron a través del reinicio
    assert [t for t, _ in sent] == [gateway.ext.MsgType.END_OF_RECORDS]
    assert "c1" not in sessions and not seen


def test_finished_client_leaves_nothing_on_disk(gateway, monkeypatch):
    _, _, seen, feed = _restart(gateway, monkeypatch)
    for stage in ("year_filter", "mean_aggregation", "join"):
        feed(_eof(stage, 0))
    assert gateway.recover_ledgers() == {}


def test_results_for_unknown_client_create_no_state(gateway, monkeypatch):
    _, sessions, seen, feed = _restart(gateway, monkeypatch)
    sessions.clear()
    feed(_batch("join_0/0", Top20("c1", "hotel", 3)))
    assert gateway.recover_ledgers() == {}


def test_pending_end_of_records_is_sent_after_reconnect(gateway, monkeypatch):
    _, _, seen, feed = _restart(gateway, monkeypatch)
    for stage in ("year_filter", "mean_aggregation"):
        feed(_eof(stage, 0))
    # El gateway cae después de ackear el último EOF, antes de mandar END_OF_RECORDS.
    monkeypatch.setattr(gateway.ext, "send_msg", lambda *a: (_ for _ in ()).throw(OSError()))
    feed(_eof("join", 0))
    seen["c1"].store.close()  # el proceso muerto suelta sus archivos (Windows no borra abiertos)

    sent, sessions, seen, _ = _restart(gateway, monkeypatch)
    assert seen["c1"].complete()
    gateway._finish_session(sessions, seen, "c1")
    assert [t for t, _ in sent] == [gateway.ext.MsgType.END_OF_RECORDS]
    assert gateway.recover_ledgers() == {}


@pytest.fixture
def pair():
    client, server = socket.socketpair()
    try:
        yield client, server
    finally:
        client.close()
        server.close()


def test_handshake_confirms_uuid_and_announces_batch_size(gateway, pair):
    client, server = pair
    client_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, "client-a"))
    gateway.ext.send_msg(client, gateway.ext.MsgType.HELLO, client_id)

    assert gateway.handshake(server) == client_id
    assert gateway.ext.recv_msg(client) == (
        gateway.ext.MsgType.HELLO_ACK, (client_id, gateway.BATCH_SIZE)
    )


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
    ext.send_msg(client, ext.MsgType.END_OF_RECORDS)

    gateway.handle_client_request(server, "c1")

    batch, eof = (partial_results.from_bytes(m) for m in published)
    assert (batch.batch_id, len(batch.results)) == ("gateway/7", 2)
    assert isinstance(eof, EofResult)
    assert [ext.recv_msg(client) for _ in range(2)] == [(ext.MsgType.ACK, None)] * 2

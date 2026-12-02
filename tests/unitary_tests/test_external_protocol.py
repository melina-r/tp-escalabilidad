import socket

import pytest

from common.protocol import external_protocol as ext


class _CountingSocket:
    """Envoltorio que cuenta cuántas veces se llama a sendall."""

    def __init__(self, sock):
        self.sock = sock
        self.sendall_calls = 0

    def sendall(self, data):
        self.sendall_calls += 1
        self.sock.sendall(data)


@pytest.fixture
def sockets():
    a, b = socket.socketpair()
    try:
        yield a, b
    finally:
        a.close()
        b.close()


@pytest.mark.parametrize(
    "results",
    [
        [],
        [(1, ["https://example.com/a", "2019-01-01"])],
        [(3, ["ñandú"]), (4, ["word", "42"]), (5, ["https://x", "123"]), (4, [])],
    ],
)
def test_result_batch_round_trip(sockets, results):
    sender, receiver = sockets

    ext.send_msg(sender, ext.MsgType.RESULT_BATCH, results)
    msg_type, body = ext.recv_msg(receiver)

    assert msg_type == ext.MsgType.RESULT_BATCH
    assert body == results
    assert ext.result_rows(msg_type, body) == results


def test_result_rows_wraps_single_result(sockets):
    sender, receiver = sockets

    ext.send_msg(sender, ext.MsgType.RESULT, 4, ["word", "7"])
    msg_type, body = ext.recv_msg(receiver)

    assert ext.result_rows(msg_type, body) == [(4, ["word", "7"])]


def test_result_rows_rejects_other_types():
    with pytest.raises(TypeError):
        ext.result_rows(ext.MsgType.ACK, None)


def test_each_message_is_sent_with_a_single_sendall(sockets):
    sender, receiver = sockets
    counting = _CountingSocket(sender)
    batch = [[("name", f"Article {i}"), ("url", f"https://e/{i}")] for i in range(50)]

    ext.send_msg(counting, ext.MsgType.ARTICLE_BATCH, 7, batch)
    ext.send_msg(counting, ext.MsgType.RESULT_BATCH, [(1, ["a", "b"])] * 50)
    ext.send_msg(counting, ext.MsgType.ACK)

    assert counting.sendall_calls == 3
    assert ext.recv_msg(receiver) == (ext.MsgType.ARTICLE_BATCH, (7, batch))
    assert ext.recv_msg(receiver) == (ext.MsgType.RESULT_BATCH, [(1, ["a", "b"])] * 50)
    assert ext.recv_msg(receiver) == (ext.MsgType.ACK, None)


def test_hello_ack_round_trip(sockets):
    sender, receiver = sockets

    ext.send_msg(sender, ext.MsgType.HELLO_ACK, "c1", 100)

    assert ext.recv_msg(receiver) == (ext.MsgType.HELLO_ACK, ("c1", 100))


def test_client_hello_returns_what_the_server_confirms(sockets):
    client, server = sockets
    # El servidor ya respondió: client_hello manda HELLO y lee el HELLO_ACK.
    ext.send_msg(server, ext.MsgType.HELLO_ACK, "c1", 100)

    assert ext.client_hello(client, "c1", 7, True) == ("c1", 100)
    assert ext.recv_msg(server) == (ext.MsgType.HELLO, ("c1", 7, True))


def test_client_hello_rejects_unexpected_reply(sockets):
    client, server = sockets
    ext.send_msg(server, ext.MsgType.ACK)

    with pytest.raises(TypeError):
        ext.client_hello(client, "c1")

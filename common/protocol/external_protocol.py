import socket as socket_module
from asyncio import IncompleteReadError

UINT32_SIZE = 4
QUERY_ID_SIZE = 1


class MsgType:
    ARTICLE = 1
    RESULT = 2
    ACK = 3
    END_OF_RECORDS = 4
    ARTICLE_BATCH = 5
    RESULT_BATCH = 6
    HELLO = 7
    HELLO_ACK = 8
    ABORTED = 9
    # Cliente -> gateway: fin de la subida, con la cantidad total de batches.
    # (END_OF_RECORDS queda para gateway -> cliente: fin de los resultados.)
    END_OF_UPLOAD = 10


class RunAborted(Exception):
    """El gateway abortó esta ejecución: hay que empezar otra con un id nuevo."""


def serialize_uint32(u):
    return u.to_bytes(UINT32_SIZE, "big")


def deserialize_uint32(b):
    return int.from_bytes(b, byteorder="big", signed=False)


def serialize_query_id(query_id):
    if not 0 <= query_id < 2 ** (QUERY_ID_SIZE * 8):
        raise ValueError(f"Query ID must fit in {QUERY_ID_SIZE} byte")
    return query_id.to_bytes(QUERY_ID_SIZE, "big")


def deserialize_query_id(b):
    if len(b) != QUERY_ID_SIZE:
        raise ValueError("Invalid query ID size")
    return int.from_bytes(b, byteorder="big", signed=False)


def serialize_string(s):
    return s.encode("utf-8")


def deserialize_string(b):
    return b.decode("utf-8")


def _recv_sized(socket, size):
    """Receives exactly 'size' bytes through the provided socket.
    If the socket is closed before, IncompleteReadError is raised."""
    buf = bytearray(size)
    pos = 0
    while pos < size:
        n = socket.recv_into(memoryview(buf)[pos:])
        if n == 0:
            raise IncompleteReadError(bytes(buf[:pos]), size)
        pos += n
    return bytes(buf)


def _recv_string(socket):
    size = deserialize_uint32(_recv_sized(socket, UINT32_SIZE))
    return deserialize_string(_recv_sized(socket, size))


def _write_string(buf, s):
    data = serialize_string(s)
    buf += serialize_uint32(len(data))
    buf += data


def _recv_article(socket):
    field_count = deserialize_uint32(_recv_sized(socket, UINT32_SIZE))
    return [(_recv_string(socket), _recv_string(socket)) for _ in range(field_count)]


def _recv_article_batch(socket):
    """(seq, artículos): seq es el número de batch que asigna el cliente."""
    seq = deserialize_uint32(_recv_sized(socket, UINT32_SIZE))
    batch_size = deserialize_uint32(_recv_sized(socket, UINT32_SIZE))
    return seq, [_recv_article(socket) for _ in range(batch_size)]


def _recv_result(socket):
    query_id = deserialize_query_id(_recv_sized(socket, QUERY_ID_SIZE))
    field_count = deserialize_uint32(_recv_sized(socket, UINT32_SIZE))
    fields = [_recv_string(socket) for _ in range(field_count)]
    return query_id, fields


def _recv_result_batch(socket):
    batch_size = deserialize_uint32(_recv_sized(socket, UINT32_SIZE))
    return [_recv_result(socket) for _ in range(batch_size)]


def _recv_empty(socket):
    return None


def _recv_hello(socket):
    """(client_id, batches de resultados que el cliente ya tiene en disco, done).
    done=True: el cliente ya guardó todo y el servidor puede olvidarlo."""
    client_id = _recv_string(socket)
    received = deserialize_uint32(_recv_sized(socket, UINT32_SIZE))
    done = deserialize_uint32(_recv_sized(socket, UINT32_SIZE))
    return client_id, received, bool(done)


def _recv_uint32(socket):
    return deserialize_uint32(_recv_sized(socket, UINT32_SIZE))


def _recv_hello_ack(socket):
    """(client_id confirmado, batch_size que el cliente debe usar)."""
    return _recv_string(socket), deserialize_uint32(_recv_sized(socket, UINT32_SIZE))


RECV_MSG_HANDLERS = {
    MsgType.ARTICLE: _recv_article,
    MsgType.RESULT: _recv_result,
    MsgType.ACK: _recv_empty,
    MsgType.END_OF_RECORDS: _recv_empty,
    MsgType.ARTICLE_BATCH: _recv_article_batch,
    MsgType.RESULT_BATCH: _recv_result_batch,
    MsgType.HELLO: _recv_hello,
    MsgType.HELLO_ACK: _recv_hello_ack,
    MsgType.ABORTED: _recv_empty,
    MsgType.END_OF_UPLOAD: _recv_uint32,
}


def _write_uint32(buf, value):
    buf += serialize_uint32(value)


def _write_hello(buf, client_id, received=0, done=False):
    _write_string(buf, client_id)
    buf += serialize_uint32(received)
    buf += serialize_uint32(int(done))


def _write_hello_ack(buf, client_id, batch_size):
    _write_string(buf, client_id)
    buf += serialize_uint32(batch_size)


def result_rows(msg_type, body):
    """Aplana RESULT y RESULT_BATCH a una lista de (query_id, fields)."""
    if msg_type == MsgType.RESULT_BATCH:
        return body
    if msg_type == MsgType.RESULT:
        return [body]
    raise TypeError(f"Expected a RESULT or RESULT_BATCH message, got {msg_type}")


def recv_msg(socket):
    msg_type = deserialize_uint32(_recv_sized(socket, UINT32_SIZE))
    msg_handler = RECV_MSG_HANDLERS[msg_type]
    return (msg_type, msg_handler(socket))


# Los serializadores escriben en un bytearray en memoria; send_msg hace un
# único sendall por mensaje. Así se evitan decenas de syscalls y segmentos TCP
# chicos por fila (que con Nagle + delayed ACK agregan latencia).


def _write_article_payload(buf, fields):
    buf += serialize_uint32(len(fields))
    for name, value in fields:
        _write_string(buf, name)
        _write_string(buf, value)


def _write_article(buf, fields):
    _write_article_payload(buf, fields)


def _write_article_batch(buf, seq, fields_list):
    buf += serialize_uint32(seq)
    buf += serialize_uint32(len(fields_list))
    for fields in fields_list:
        _write_article_payload(buf, fields)


def _write_result(buf, query_id, fields):
    buf += serialize_query_id(query_id)
    buf += serialize_uint32(len(fields))
    for field in fields:
        _write_string(buf, field)


def _write_result_batch(buf, results):
    """results: lista de (query_id, fields)."""
    buf += serialize_uint32(len(results))
    for query_id, fields in results:
        _write_result(buf, query_id, fields)


def _write_empty(buf):
    pass


SEND_MSG_HANDLERS = {
    MsgType.ARTICLE: _write_article,
    MsgType.ARTICLE_BATCH: _write_article_batch,
    MsgType.RESULT: _write_result,
    MsgType.RESULT_BATCH: _write_result_batch,
    MsgType.ACK: _write_empty,
    MsgType.END_OF_RECORDS: _write_empty,
    MsgType.HELLO: _write_hello,
    MsgType.HELLO_ACK: _write_hello_ack,
    MsgType.ABORTED: _write_empty,
    MsgType.END_OF_UPLOAD: _write_uint32,
}


def encode_msg(msg_type, *args):
    buf = bytearray(serialize_uint32(msg_type))
    SEND_MSG_HANDLERS[msg_type](buf, *args)
    return buf


def send_msg(socket, msg_type, *args):
    socket.sendall(encode_msg(msg_type, *args))


def enable_keepalive(socket):
    """Si el otro extremo muere sin mandar FIN (docker kill), el recv() ocioso
    falla en ~25s en vez de bloquearse para siempre."""
    socket.setsockopt(socket_module.SOL_SOCKET, socket_module.SO_KEEPALIVE, 1)
    for option, value in (
        ("TCP_KEEPIDLE", 10),
        ("TCP_KEEPINTVL", 5),
        ("TCP_KEEPCNT", 3),
    ):
        if hasattr(socket_module, option):
            socket.setsockopt(
                socket_module.IPPROTO_TCP, getattr(socket_module, option), value
            )


def client_hello(socket, client_id, received=0, done=False):
    """Handshake del lado cliente: HELLO(client_id, received, done) -> HELLO_ACK.
    Devuelve (client_id confirmado por el servidor, batch_size), o lanza RunAborted."""
    send_msg(socket, MsgType.HELLO, client_id, received, done)
    msg_type, body = recv_msg(socket)
    if msg_type == MsgType.ABORTED:
        raise RunAborted(client_id)
    if msg_type != MsgType.HELLO_ACK:
        raise TypeError(f"Expected a HELLO_ACK message, got {msg_type}")
    return body

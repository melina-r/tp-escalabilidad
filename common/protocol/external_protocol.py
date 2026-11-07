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


def _send_string(socket, s):
    data = serialize_string(s)
    socket.sendall(serialize_uint32(len(data)) + data)


def _recv_article(socket):
    field_count = deserialize_uint32(_recv_sized(socket, UINT32_SIZE))
    return [_recv_string(socket) for _ in range(field_count)]

def _recv_article_batch(socket):
    batch_size = deserialize_uint32(_recv_sized(socket, UINT32_SIZE))
    return [_recv_article(socket) for _ in range(batch_size)]

def _recv_result(socket):
    query_id = deserialize_query_id(_recv_sized(socket, QUERY_ID_SIZE))
    field_count = deserialize_uint32(_recv_sized(socket, UINT32_SIZE))
    fields = [_recv_string(socket) for _ in range(field_count)]
    return query_id, fields

def _recv_result_batch(socket):
    # CANT_RESULTS | RESULT_1 | RESULT_2 | ... | RESULT_N
    batch_size = deserialize_uint32(_recv_sized(socket, UINT32_SIZE))
    results = []
    for _ in range(batch_size):
        query_id, fields = _recv_result(socket)
        results.append((query_id, fields))
    return results


def _recv_empty(socket):
    return None


RECV_MSG_HANDLERS = {
    MsgType.ARTICLE: _recv_article,
    MsgType.RESULT: _recv_result,
    MsgType.ACK: _recv_empty,
    MsgType.END_OF_RECORDS: _recv_empty,
    MsgType.ARTICLE_BATCH: _recv_article_batch,
    MsgType.RESULT_BATCH: _recv_result_batch,
}


def recv_msg(socket):
    msg_type = deserialize_uint32(_recv_sized(socket, UINT32_SIZE))
    msg_handler = RECV_MSG_HANDLERS[msg_type]
    return (msg_type, msg_handler(socket))

def _send_article_payload(socket, fields):
    socket.sendall(serialize_uint32(len(fields)))
    for field in fields:
        _send_string(socket, field)

def _send_article(socket, fields):
    socket.sendall(serialize_uint32(MsgType.ARTICLE))
    _send_article_payload(socket, fields)

def _send_article_batch(socket, fields_list):
    socket.sendall(serialize_uint32(MsgType.ARTICLE_BATCH))
    socket.sendall(serialize_uint32(len(fields_list)))
    for fields in fields_list:
        _send_article_payload(socket, fields)

def _send_result(socket, query_id, fields):
    socket.sendall(serialize_uint32(MsgType.RESULT))
    socket.sendall(serialize_query_id(query_id))
    socket.sendall(serialize_uint32(len(fields)))
    for field in fields:
        _send_string(socket, field)

def _send_result_batch(socket, results):
    socket.sendall(serialize_uint32(MsgType.RESULT_BATCH))
    socket.sendall(serialize_uint32(len(results)))
    for query_id, fields in results:
        _send_result(socket, query_id, fields)

def _send_ack(socket):
    socket.sendall(serialize_uint32(MsgType.ACK))


def _send_end_of_records(socket):
    socket.sendall(serialize_uint32(MsgType.END_OF_RECORDS))


SEND_MSG_HANDLERS = {
    MsgType.ARTICLE: _send_article,
    MsgType.ARTICLE_BATCH: _send_article_batch,
    MsgType.RESULT: _send_result,
    MsgType.ACK: _send_ack,
    MsgType.END_OF_RECORDS: _send_end_of_records,
    MsgType.RESULT_BATCH: _send_result_batch,
}


def send_msg(socket, msg_type, *args):
    msg_handler = SEND_MSG_HANDLERS[msg_type]
    msg_handler(socket, *args)

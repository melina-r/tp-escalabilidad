from asyncio import IncompleteReadError
from pickletools import uint8

from common.article import Article, ArticleFieldType

# # index,abstract,date_created,date_modified,in_language,name,url

"""
El cliente envia cada articulo como:

MSG_TYPE | TOTAL_SIZE | MSG_CONTENT

Cada campo se envia como:

FIELD_TYPE | FIELD_SIZE | FIELD_CONTENT 


"""
# ,abstract,date_created,date_modified,in_language,name,url
ARTICLE_COLS = ["abstract", "date_created", "date_modified", "in_language", "name", "url"]

TYPE_SIZE = 1
UINT32_SIZE = 4

class MsgType:
    ARTICLE = 1
    RESULT = 2
    ACK = 3
    END_OF_RECORDS = 4

## SERIALIZERS ------------------------------------------------- #


def serialize_type(t):
    return t.to_bytes(TYPE_SIZE, "big")


def serialize_uint32(u):
    return u.to_bytes(UINT32_SIZE, "big")


def serialize_string(s):
    return s.encode("utf-8")


def _serialize_field(field_type, field_content):
    field_content_bytes = serialize_string(field_content)
    field_size_bytes = serialize_uint32(len(field_content_bytes))
    return serialize_type(field_type) + field_size_bytes + field_content_bytes


## DESERIALIZERS ----------------------------------------------- #


def deserialize_type(b):
    return uint8.from_bytes(b, byteorder="big", signed=False)

def deserialize_uint32(b):
    return int.from_bytes(b, byteorder="big", signed=False)


def deserialize_string(b):
    return b.decode("utf-8")


def _deserialize_field(data):
    if len(data) < TYPE_SIZE + UINT32_SIZE:
        raise ValueError("Data is too short to contain a field")
    field_type = deserialize_type(data[:TYPE_SIZE])
    field_size = deserialize_uint32(data[TYPE_SIZE:TYPE_SIZE + UINT32_SIZE])
    field_content = deserialize_string(data[TYPE_SIZE + UINT32_SIZE:TYPE_SIZE + UINT32_SIZE + field_size])
    return (field_type, field_content, TYPE_SIZE + UINT32_SIZE + field_size)


## SENDERS ---------------------------------------------------- #


def _send_string(socket, s):
    data = serialize_string(s)
    socket.sendall(serialize_uint32(len(data)) + data)


def _send_article(socket, fields: dict):
    fields_data = []
    for field, value in fields.items():
        if field in ARTICLE_COLS:
            field_type = ArticleFieldType.to_field_type(field)
            data = _serialize_field(field_type, value)
            fields_data.append(data)

    data = b"".join(fields_data)
    socket.sendall(serialize_type(MsgType.ARTICLE))
    socket.sendall(serialize_uint32(len(data)))
    socket.sendall(data)


# TODO: adaptar a protocolo TLV 
def _send_result(socket, rows):
    socket.sendall(serialize_type(MsgType.RESULT))
    socket.sendall(serialize_uint32(len(rows)))
    for row in rows:
        _send_string(socket, row)


def _send_ack(socket):
    socket.sendall(serialize_type(MsgType.ACK))


def _send_end_of_records(socket):
    socket.sendall(serialize_type(MsgType.END_OF_RECORDS))


SEND_MSG_HANDLERS = {
    MsgType.ARTICLE: _send_article,
    MsgType.RESULT: _send_result,
    MsgType.ACK: _send_ack,
    MsgType.END_OF_RECORDS: _send_end_of_records,
}


def send_msg(socket, msg_type, *args):
    msg_handler = SEND_MSG_HANDLERS[msg_type]
    msg_handler(socket, *args)


## RECEIVERS -------------------------------------------------- #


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


def _recv_article(socket) -> Article:
    size = deserialize_uint32(_recv_sized(socket, UINT32_SIZE))
    data = _recv_sized(socket, size)
    article = {}
    offset = 0

    while offset < size:
        field_type, field_content, consumed = _deserialize_field(data[offset:])
        field_name = ArticleFieldType.from_field_type(field_type)
        article[field_name] = field_content
        offset += consumed
        
    return Article.__from_dict__(article)


def _recv_result(socket):
    result_size = deserialize_uint32(_recv_sized(socket, UINT32_SIZE))
    return [_recv_string(socket) for _ in range(result_size)]


def _recv_empty(socket):
    return None


RECV_MSG_HANDLERS = {
    MsgType.ARTICLE: _recv_article,
    MsgType.RESULT: _recv_result,
    MsgType.ACK: _recv_empty,
    MsgType.END_OF_RECORDS: _recv_empty,
}

def recv_msg(socket):
    msg_type = deserialize_type(_recv_sized(socket, TYPE_SIZE))
    msg_handler = RECV_MSG_HANDLERS[msg_type]
    return (msg_type, msg_handler(socket))

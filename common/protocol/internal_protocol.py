from enum import Enum

from common.article import ArticleFieldType

AMOUNT_SIZE = 4
LENGTH_SIZE = 2
TYPE_SIZE = 1


class FieldType(Enum):
    EndOfMessage = 0
    Uuid = 1
    Url = 2
    Title = 3
    Lang = 4
    Timestamp = 5
    Text = 6
    Word = 7
    Count = 8

    def to_bytes(self):
        return self.value.to_bytes(TYPE_SIZE, "big")


# Orden posicional de los campos de un artículo (compartido por gateway y workers)
ARTICLE_FIELD_ORDER = [
    ArticleFieldType.URL,
    ArticleFieldType.NAME,
    ArticleFieldType.IN_LANGUAGE,
    ArticleFieldType.DATE_CREATED,
    ArticleFieldType.DATE_MODIFIED,
    ArticleFieldType.ABSTRACT,
]


def serialize_string_field(field_type, value):
    """Serializa un campo de texto como TYPE | LENGTH | bytes."""
    bytes_value = value.encode("utf-8")
    data = serialize_type(field_type)
    data += len(bytes_value).to_bytes(LENGTH_SIZE, "big")
    data += bytes_value
    return data


def serialize_int_field(field_type, value):
    """Serializa un campo entero como TYPE | LENGTH | 4 bytes."""
    bytes_value = int(value).to_bytes(AMOUNT_SIZE, "big")
    data = serialize_type(field_type)
    data += len(bytes_value).to_bytes(LENGTH_SIZE, "big")
    data += bytes_value
    return data

def serialize_type(type):
    return type.to_bytes(TYPE_SIZE, "big")

def serialize_field(field_type, value):
    if isinstance(value, int):
        return serialize_int_field(field_type, value)
    return serialize_string_field(field_type, value)


def serialize_uuid(uuid):
    return serialize_string_field(FieldType.Uuid, uuid)


def serialize_eof_message(message):
    """Serializa un EOF: total_length + uuid + marcador EndOfMessage."""
    uuid_data = serialize_uuid(message[0])
    eof_data = FieldType.EndOfMessage.to_bytes() + (0).to_bytes(LENGTH_SIZE, "big")
    total_length = len(uuid_data) + len(eof_data)
    data = total_length.to_bytes(LENGTH_SIZE, "big")
    data += uuid_data + eof_data
    return data


def serialize(message):
    """Serializa un mensaje: [uuid] para EOF, o
    [uuid, (FieldType, valor), (FieldType, valor), ...] para data."""
    if len(message) == 1:
        return serialize_eof_message(message)

    uuid_data = serialize_uuid(message[0])
    body = b""
    for field_type, value in message[1:]:
        body += serialize_field(field_type, value)
    data = uuid_data + body
    return len(data).to_bytes(LENGTH_SIZE, "big") + data


def serialize_result_message(message):
    """Serializa [uuid, [(str, int), ...]] — pares (palabra/valor, cantidad).
    Equivalente al serialize_top_message del TP coordinación."""
    uuid, pairs = message
    data = serialize_uuid(uuid)
    for name, count in pairs:
        data += serialize_string_field(FieldType.Word, name)
        data += serialize_int_field(FieldType.Count, count)
    return len(data).to_bytes(LENGTH_SIZE, "big") + data


def deserialize_field(data):
    """Deserializa un campo TLV según su tag.
    Devuelve (valor, bytes_consumidos)."""
    
    field_type = FieldType(data[0])
    length = int.from_bytes(data[TYPE_SIZE : TYPE_SIZE + LENGTH_SIZE], "big")
    raw = data[TYPE_SIZE + LENGTH_SIZE : TYPE_SIZE + LENGTH_SIZE + length]
    if field_type == FieldType.EndOfMessage:
        value = None
    elif field_type in (FieldType.Count,):
        value = int.from_bytes(raw, "big")
    elif field_type == FieldType.Timestamp:
        value = int.from_bytes(raw, "big") if len(raw) == AMOUNT_SIZE else raw.decode("utf-8")
    else:
        value = raw.decode("utf-8")
    return value, TYPE_SIZE + LENGTH_SIZE + length


def deserialize(message):
    """Devuelve una lista de valores posicionales.
    [uuid] indica EOF — igual que en el TP coordinación."""
    total_length = int.from_bytes(message[:LENGTH_SIZE], "big")
    data = message[LENGTH_SIZE : LENGTH_SIZE + total_length]

    uuid, offset = deserialize_uuid(data)

    if offset >= len(data):
        return [uuid]

    fields = [uuid]
    while offset < len(data):
        value, consumed = deserialize_field(data[offset:])
        offset += consumed
        if value is None:  # EndOfMessage
            break
        fields.append(value)
    return fields


def deserialize_uuid(data):
    """Deserializa el primer campo esperando que sea un Uuid.
    Devuelve (uuid, bytes_consumidos)."""
    type_value = data[0]
    if type_value != FieldType.Uuid.value:
        raise ValueError(f"Expected Uuid type, got {type_value}")
    length = int.from_bytes(data[TYPE_SIZE : TYPE_SIZE + LENGTH_SIZE], "big")
    uuid = data[
        TYPE_SIZE + LENGTH_SIZE : TYPE_SIZE + LENGTH_SIZE + length
    ].decode("utf-8")
    return uuid, TYPE_SIZE + LENGTH_SIZE + length


def deserialize_result_message(message):
    """Devuelve (uuid, [(str, int), ...]) — pares palabra/cantidad."""
    fields = deserialize(message)
    uuid = fields[0]
    values = fields[1:]
    pairs = [(values[i], values[i + 1]) for i in range(0, len(values), 2)]
    return uuid, pairs
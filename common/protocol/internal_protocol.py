from enum import Enum

TYPE_SIZE = 1
LENGTH_SIZE = 4
INTEGER_SIZE = 4


class FieldType(Enum):
    CLIENT_ID = 0
    ABSTRACT = 1
    DATE_CREATED = 2
    DATE_MODIFIED = 3
    IN_LANGUAGE = 4
    NAME = 5
    URL = 6
    YEAR = 7
    WORD = 8
    COUNT = 9
    EN_COUNT = 10
    FR_COUNT = 11
    WORD_COUNT = 12
    BATCH_ITEM = 13
    REPLICA_ID = 14
    BATCH_ID = 15
    EMITTER_ID = 16
    EMITTED_COUNT = 17
    STAGE = 18

    def to_bytes(self):
        return self.value.to_bytes(TYPE_SIZE, "big")

    @staticmethod
    def from_bytes(data):
        if len(data) != TYPE_SIZE:
            raise ValueError("Invalid field type size")
        try:
            return FieldType(int.from_bytes(data, "big"))
        except ValueError as error:
            raise ValueError(f"Unknown field type: {data[0]}") from error


class TypeResult(Enum):
    EOF = 0
    BEFORE_2020_EN = 1
    SHARED_WORD = 2
    TOP_20 = 3
    LONG_ARTICLE = 4
    CLEANED_WORDS = 5
    WORD_COUNT = 6
    ARTICLE_WORD_COUNT = 7
    ARTICLE = 8
    BATCH = 9
    CLIENT_ABORTED = 10

    def to_bytes(self):
        return self.value.to_bytes(TYPE_SIZE, "big")

    @staticmethod
    def from_bytes(data):
        if len(data) != TYPE_SIZE:
            raise ValueError("Invalid result type size")
        try:
            return TypeResult(int.from_bytes(data, "big"))
        except ValueError as error:
            raise ValueError(f"Unknown result type: {data[0]}") from error


def _serialize_value(value):
    if isinstance(value, int):
        return value.to_bytes(INTEGER_SIZE, "big", signed=False)
    if isinstance(value, bytes):
        return value
    if isinstance(value, str):
        return value.encode("utf-8")
    raise TypeError(f"Unsupported field value type: {type(value).__name__}")


def deserialize_string(b):
    return b.decode("utf-8")


def serialize_field(field_type, value):
    data = _serialize_value(value)
    return field_type.to_bytes() + len(data).to_bytes(LENGTH_SIZE, "big") + data


def deserialize_fields(data):
    fields = []
    offset = 0
    integer_fields = {
        FieldType.YEAR,
        FieldType.COUNT,
        FieldType.EN_COUNT,
        FieldType.FR_COUNT,
        FieldType.WORD_COUNT,
        FieldType.REPLICA_ID,
        FieldType.EMITTER_ID,
        FieldType.EMITTED_COUNT,
    }

    while offset < len(data):
        header_size = TYPE_SIZE + LENGTH_SIZE
        if len(data) - offset < header_size:
            raise ValueError("Incomplete field header")

        field_type = FieldType.from_bytes(data[offset : offset + TYPE_SIZE])
        offset += TYPE_SIZE
        field_size = int.from_bytes(data[offset : offset + LENGTH_SIZE], "big")
        offset += LENGTH_SIZE

        end = offset + field_size
        if end > len(data):
            raise ValueError("Field size exceeds message size")

        raw = data[offset:end]
        offset = end
        if field_type in integer_fields:
            if len(raw) != INTEGER_SIZE:
                raise ValueError(f"Invalid integer size for {field_type.name}")
            value = int.from_bytes(raw, "big", signed=False)
        elif field_type == FieldType.BATCH_ITEM:
            value = raw
        else:
            value = raw.decode("utf-8")
        fields.append((field_type, value))

    return fields


def serialize_result(result_type, fields):
    content = b"".join(
        serialize_field(field_type, value) for field_type, value in fields
    )
    return result_type.to_bytes() + len(content).to_bytes(LENGTH_SIZE, "big") + content


def deserialize_result(data, expected_type):
    header_size = TYPE_SIZE + LENGTH_SIZE
    if len(data) < header_size:
        raise ValueError("Result message is too short")

    result_type = TypeResult.from_bytes(data[:TYPE_SIZE])
    if result_type != expected_type:
        raise ValueError(f"Expected {expected_type.name}, got {result_type.name}")

    content_size = int.from_bytes(data[TYPE_SIZE:header_size], "big")
    content = data[header_size:]
    if len(content) != content_size:
        raise ValueError("Result size does not match message size")
    return deserialize_fields(content)

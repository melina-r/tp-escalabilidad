from abc import abstractmethod, ABC
from enum import Enum


TYPE_SIZE = 1
LENGTH_SIZE = 4
INTEGER_SIZE = 4


class FieldType(Enum):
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
    if isinstance(value, str):
        return value.encode("utf-8")
    raise TypeError(f"Unsupported field value type: {type(value).__name__}")


def serialize_field(field_type, value):
    raw = _serialize_value(value)
    return field_type.to_bytes() + len(raw).to_bytes(LENGTH_SIZE, "big") + raw


def _deserialize_fields(data):
    fields = []
    offset = 0
    integer_fields = {
        FieldType.YEAR,
        FieldType.COUNT,
        FieldType.EN_COUNT,
        FieldType.FR_COUNT,
        FieldType.WORD_COUNT,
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
        else:
            value = raw.decode("utf-8")
        fields.append((field_type, value))

    return fields


def _serialize_result(result_type, fields):
    content = b"".join(
        serialize_field(field_type, value) for field_type, value in fields
    )
    return result_type.to_bytes() + len(content).to_bytes(LENGTH_SIZE, "big") + content


def _deserialize_result(data, expected_type):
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
    return _deserialize_fields(content)

class Article:
    def __init__(self, url, date_created, date_modified, in_language, name, abstract):
        self.url = url
        self.date_created = date_created
        self.date_modified = date_modified
        self.in_language = in_language
        self.name = name
        self.abstract = abstract

    def to_tlv(self):
        fields = [
            (FieldType.URL, self.url),
            (FieldType.DATE_CREATED, self.date_created),
            (FieldType.DATE_MODIFIED, self.date_modified),
            (FieldType.IN_LANGUAGE, self.in_language),
            (FieldType.NAME, self.name),
            (FieldType.ABSTRACT, self.abstract),
        ]
        return _serialize_result(TypeResult.ARTICLE, fields)

    @staticmethod
    def from_bytes(data):
        values = dict(_deserialize_result(data, TypeResult.ARTICLE))
        try:
            return Article(
                values[FieldType.URL],
                values[FieldType.DATE_CREATED],
                values[FieldType.DATE_MODIFIED],
                values[FieldType.IN_LANGUAGE],
                values[FieldType.NAME],
                values[FieldType.ABSTRACT],
            )
        except KeyError as error:
            raise ValueError("Missing required fields for Article") from error



class PartialResult(ABC):
    def __init__(self, client):
        self.client = client

    @abstractmethod
    def to_tlv(self):
        raise NotImplementedError("Subclasses must implement to_tlv()")

    @abstractmethod
    def from_bytes(data):
        raise NotImplementedError("Subclasses must implement from_bytes()")

class Before2020En(PartialResult):
    def __init__(self, url, date_modified):
        self.url = url
        self.date_modified = date_modified

    def to_tlv(self):
        return _serialize_result(
            TypeResult.BEFORE_2020_EN,
            [(FieldType.URL, self.url), (FieldType.DATE_MODIFIED, self.date_modified)],
        )

    @staticmethod
    def from_bytes(data):
        values = dict(_deserialize_result(data, TypeResult.BEFORE_2020_EN))
        try:
            return Before2020En(values[FieldType.URL], values[FieldType.DATE_MODIFIED])
        except KeyError as error:
            raise ValueError("Missing required fields for Before2020En") from error



class SharedWord(PartialResult):
    def __init__(self, word):
        self.word = word

    def to_tlv(self):
        return _serialize_result(TypeResult.SHARED_WORD, [(FieldType.WORD, self.word)])

    @staticmethod
    def from_bytes(data):
        values = dict(_deserialize_result(data, TypeResult.SHARED_WORD))
        if FieldType.WORD not in values:
            raise ValueError("Missing required field for SharedWord")
        return SharedWord(values[FieldType.WORD])



class Top20(PartialResult):
    def __init__(self, word, count):
        self.word = word
        self.count = count

    def to_tlv(self):
        return _serialize_result(
            TypeResult.TOP_20,
            [(FieldType.WORD, self.word), (FieldType.COUNT, self.count)],
        )

    @staticmethod
    def from_bytes(data):
        values = dict(_deserialize_result(data, TypeResult.TOP_20))
        try:
            return Top20(values[FieldType.WORD], values[FieldType.COUNT])
        except KeyError as error:
            raise ValueError("Missing required fields for Top20") from error

    def __add__(self, other):
        if not isinstance(other, Top20):
            return NotImplemented
        if self.word != other.word:
            raise ValueError("Cannot add Top20 objects with different words")
        return Top20(self.word, self.count + other.count)



class LongArticle(PartialResult):
    def __init__(self, url, word_count):
        self.url = url
        self.word_count = word_count

    def to_tlv(self):
        return _serialize_result(
            TypeResult.LONG_ARTICLE,
            [(FieldType.URL, self.url), (FieldType.WORD_COUNT, self.word_count)],
        )

    @staticmethod
    def from_bytes(data):
        values = dict(_deserialize_result(data, TypeResult.LONG_ARTICLE))
        try:
            return LongArticle(values[FieldType.URL], values[FieldType.WORD_COUNT])
        except KeyError as error:
            raise ValueError("Missing required fields for LongArticle") from error



class CleanedWords(PartialResult):
    def __init__(self, in_language, url, year, words):
        self.in_language = in_language
        self.url = url
        self.year = year
        self.words = words

    def to_tlv(self):
        fields = [
            (FieldType.IN_LANGUAGE, self.in_language),
            (FieldType.URL, self.url),
            (FieldType.YEAR, self.year),
        ]
        fields.extend((FieldType.WORD, word) for word in self.words)
        return _serialize_result(TypeResult.CLEANED_WORDS, fields)

    @staticmethod
    def from_bytes(data):
        fields = _deserialize_result(data, TypeResult.CLEANED_WORDS)
        values = dict(fields)
        words = [value for field_type, value in fields if field_type == FieldType.WORD]
        try:
            return CleanedWords(
                values[FieldType.IN_LANGUAGE],
                values[FieldType.URL],
                values[FieldType.YEAR],
                words,
            )
        except KeyError as error:
            raise ValueError("Missing required fields for CleanedWords") from error



class WordCount(PartialResult):
    def __init__(self, word, count, lang=None):
        self.word = word
        self.count = count
        self.lang = lang if lang is not None else {"en": 0, "fr": 0}

    def to_tlv(self):
        return _serialize_result(
            TypeResult.WORD_COUNT,
            [
                (FieldType.WORD, self.word),
                (FieldType.COUNT, self.count),
                (FieldType.EN_COUNT, self.lang.get("en", 0)),
                (FieldType.FR_COUNT, self.lang.get("fr", 0)),
            ],
        )

    @staticmethod
    def from_bytes(data):
        values = dict(_deserialize_result(data, TypeResult.WORD_COUNT))
        try:
            return WordCount(
                values[FieldType.WORD],
                values[FieldType.COUNT],
                {"en": values[FieldType.EN_COUNT], "fr": values[FieldType.FR_COUNT]},
            )
        except KeyError as error:
            raise ValueError("Missing required fields for WordCount") from error

    def __add__(self, other):
        if not isinstance(other, WordCount):
            return NotImplemented
        if self.word != other.word:
            raise ValueError("Cannot add WordCount objects with different words")
        new_lang = {
            "en": self.lang.get("en", 0) + other.lang.get("en", 0),
            "fr": self.lang.get("fr", 0) + other.lang.get("fr", 0),
        }
        return WordCount(self.word, self.count + other.count, new_lang)

class ArticleWordCount(PartialResult):
    def __init__(self, url, word_count, year):
        self.url = url
        self.word_count = word_count
        self.year = year

    def to_tlv(self):
        return _serialize_result(
            TypeResult.ARTICLE_WORD_COUNT,
            [
                (FieldType.URL, self.url),
                (FieldType.WORD_COUNT, self.word_count),
                (FieldType.YEAR, self.year),
            ],
        )

    @staticmethod
    def from_bytes(data):
        values = dict(_deserialize_result(data, TypeResult.ARTICLE_WORD_COUNT))
        try:
            return ArticleWordCount(
                values[FieldType.URL],
                values[FieldType.WORD_COUNT],
                values[FieldType.YEAR],
            )
        except KeyError as error:
            raise ValueError("Missing required fields for ArticleWordCount") from error


RESULT_DESERIALIZERS = {
    TypeResult.BEFORE_2020_EN: Before2020En.from_bytes,
    TypeResult.SHARED_WORD: SharedWord.from_bytes,
    TypeResult.TOP_20: Top20.from_bytes,
    TypeResult.LONG_ARTICLE: LongArticle.from_bytes,
    TypeResult.CLEANED_WORDS: CleanedWords.from_bytes,
    TypeResult.WORD_COUNT: WordCount.from_bytes,
    TypeResult.ARTICLE_WORD_COUNT: ArticleWordCount.from_bytes,
}


def from_bytes(data):
    if len(data) < TYPE_SIZE:
        raise ValueError("Result message is empty")
    result_type = TypeResult.from_bytes(data[:TYPE_SIZE])
    return RESULT_DESERIALIZERS[result_type](data)

from abc import ABC, abstractmethod

from common.protocol.internal_protocol import (
    LENGTH_SIZE,
    TYPE_SIZE,
    FieldType,
    TypeResult,
    deserialize_result,
    deserialize_string,
    serialize_result,
)


class PartialResult(ABC):
    def __init__(self, client):
        self.client = client

    @abstractmethod
    def to_tlv(self):
        raise NotImplementedError("Subclasses must implement to_tlv()")

    @abstractmethod
    def from_bytes(data, client=None):
        raise NotImplementedError("Subclasses must implement from_bytes()")

    @staticmethod
    def extract_client_id(data):
        offset = TYPE_SIZE + LENGTH_SIZE
        if len(data) < offset:
            raise ValueError("Data is too short to extract client ID")

        field_type = FieldType(data[offset])
        if field_type != FieldType.CLIENT_ID:
            raise ValueError("First field is not CLIENT_ID")

        length = int.from_bytes(
            data[offset + TYPE_SIZE : offset + TYPE_SIZE + LENGTH_SIZE], "big"
        )
        if len(data) < offset + TYPE_SIZE + LENGTH_SIZE + length:
            raise ValueError("Data is too short to extract client ID value")

        client_id_bytes = data[
            offset + TYPE_SIZE + LENGTH_SIZE : offset + TYPE_SIZE + LENGTH_SIZE + length
        ]
        return deserialize_string(client_id_bytes)


class EofResult(PartialResult):
    """EOF de un cliente.

    `seen` contiene los ids de las réplicas de la etapa consumidora que ya
    procesaron este EOF. Se usa para hacer circular el EOF como token por la
    cola de entrada compartida (ver common/utils/eof_token.py). Un EOF recién
    emitido hacia la etapa siguiente siempre sale con `seen` vacío.

    `stage` nombra la etapa emisora: los `emitter_id` se repiten entre etapas
    (year_filter_0, join_0...), así que el gateway cuenta (stage, emitter_id).
    """

    def __init__(self, client, seen=(), emitter_id=-1, emitted=None, stage=None):
        super().__init__(client)
        self.seen = set(seen)
        self.emitter_id = emitter_id
        self.emitted = emitted
        self.stage = stage

    def to_tlv(self):
        fields = [(FieldType.CLIENT_ID, self.client)]
        if self.emitter_id >= 0:
            fields.append((FieldType.EMITTER_ID, self.emitter_id))
        if self.emitted is not None:
            fields.append((FieldType.EMITTED_COUNT, self.emitted))
        if self.stage is not None:
            fields.append((FieldType.STAGE, self.stage))
        fields.extend([(FieldType.REPLICA_ID, replica_id) for replica_id in self.seen])
        return serialize_result(TypeResult.EOF, fields)

    @staticmethod
    def from_bytes(data, client=None):
        fields = deserialize_result(data, TypeResult.EOF)
        values = dict(fields)
        seen = [
            value for field_type, value in fields if field_type == FieldType.REPLICA_ID
        ]
        return EofResult(
            values[FieldType.CLIENT_ID],
            seen,
            values.get(FieldType.EMITTER_ID, -1),
            values.get(FieldType.EMITTED_COUNT),
            values.get(FieldType.STAGE),
        )


class BatchResult(PartialResult):
    def __init__(self, client, results, batch_id, emitter_id=-1, stage=None):
        super().__init__(client)
        if not results:
            raise ValueError("BatchResult must contain at least one result")
        if any(
            not isinstance(result, PartialResult)
            or isinstance(result, (EofResult, BatchResult))
            or result.client != client
            for result in results
        ):
            raise ValueError("Batch items must be non-EOF results for the same client")
        self.results = list(results)
        self.batch_id = batch_id
        self.emitter_id = emitter_id
        self.stage = stage

    def to_tlv(self):
        fields = [
            (FieldType.CLIENT_ID, self.client),
            (FieldType.BATCH_ID, self.batch_id),
        ]
        if self.emitter_id >= 0:
            fields.append((FieldType.EMITTER_ID, self.emitter_id))
        if self.stage is not None:
            fields.append((FieldType.STAGE, self.stage))
        fields.extend(
            (FieldType.BATCH_ITEM, result.to_tlv()) for result in self.results
        )
        return serialize_result(TypeResult.BATCH, fields)

    @staticmethod
    def from_bytes(data):
        fields = deserialize_result(data, TypeResult.BATCH)
        values = dict(fields)
        try:
            client = values[FieldType.CLIENT_ID]
        except KeyError as error:
            raise ValueError("Missing required field for BatchResult") from error
        items = [
            from_bytes(value)
            for field_type, value in fields
            if field_type == FieldType.BATCH_ITEM
        ]
        try:
            return BatchResult(
                client,
                items,
                values.get(FieldType.BATCH_ID),
                values.get(FieldType.EMITTER_ID, -1),
                values.get(FieldType.STAGE),
            )
        except ValueError as error:
            raise ValueError("Invalid BatchResult items") from error


class Article(PartialResult):
    def __init__(
        self, client, url, date_created, date_modified, in_language, name, abstract
    ):
        super().__init__(client)
        self.url = url
        self.date_created = date_created
        self.date_modified = date_modified
        self.in_language = in_language
        self.name = name
        self.abstract = abstract

    def to_tlv(self):
        fields = [
            (FieldType.CLIENT_ID, self.client),
            (FieldType.URL, self.url),
            (FieldType.DATE_CREATED, self.date_created),
            (FieldType.DATE_MODIFIED, self.date_modified),
            (FieldType.IN_LANGUAGE, self.in_language),
            (FieldType.NAME, self.name),
            (FieldType.ABSTRACT, self.abstract),
        ]
        return serialize_result(TypeResult.ARTICLE, fields)

    @staticmethod
    def from_bytes(data, client=None):
        values = dict(deserialize_result(data, TypeResult.ARTICLE))
        try:
            return Article(
                client if client is not None else values[FieldType.CLIENT_ID],
                values[FieldType.URL],
                values[FieldType.DATE_CREATED],
                values[FieldType.DATE_MODIFIED],
                values[FieldType.IN_LANGUAGE],
                values[FieldType.NAME],
                values[FieldType.ABSTRACT],
            )
        except KeyError as error:
            raise ValueError("Missing required fields for Article") from error


class Before2020En(PartialResult):
    def __init__(self, client, url, date_modified):
        super().__init__(client)
        self.url = url
        self.date_modified = date_modified

    def to_tlv(self):
        return serialize_result(
            TypeResult.BEFORE_2020_EN,
            [
                (FieldType.CLIENT_ID, self.client),
                (FieldType.URL, self.url),
                (FieldType.DATE_MODIFIED, self.date_modified),
            ],
        )

    @staticmethod
    def from_bytes(data):
        values = dict(deserialize_result(data, TypeResult.BEFORE_2020_EN))
        try:
            return Before2020En(
                values[FieldType.CLIENT_ID],
                values[FieldType.URL],
                values[FieldType.DATE_MODIFIED],
            )
        except KeyError as error:
            raise ValueError("Missing required fields for Before2020En") from error


class SharedWord(PartialResult):
    def __init__(self, client, word):
        super().__init__(client)
        self.word = word

    def to_tlv(self):
        return serialize_result(
            TypeResult.SHARED_WORD,
            [(FieldType.CLIENT_ID, self.client), (FieldType.WORD, self.word)],
        )

    @staticmethod
    def from_bytes(data):
        values = dict(deserialize_result(data, TypeResult.SHARED_WORD))
        if FieldType.WORD not in values:
            raise ValueError("Missing required field for SharedWord")
        return SharedWord(values[FieldType.CLIENT_ID], values[FieldType.WORD])


class Top20(PartialResult):
    def __init__(self, client, word, count):
        super().__init__(client)
        self.word = word
        self.count = count

    def to_tlv(self):
        return serialize_result(
            TypeResult.TOP_20,
            [
                (FieldType.CLIENT_ID, self.client),
                (FieldType.WORD, self.word),
                (FieldType.COUNT, self.count),
            ],
        )

    @staticmethod
    def from_bytes(data):
        values = dict(deserialize_result(data, TypeResult.TOP_20))
        try:
            return Top20(
                values[FieldType.CLIENT_ID],
                values[FieldType.WORD],
                values[FieldType.COUNT],
            )
        except KeyError as error:
            raise ValueError("Missing required fields for Top20") from error

    def __add__(self, other):
        if not isinstance(other, Top20):
            return NotImplemented
        if self.client != other.client:
            raise ValueError("Cannot add Top20 objects with different clients")
        if self.word != other.word:
            raise ValueError("Cannot add Top20 objects with different words")
        return Top20(self.client, self.word, self.count + other.count)


class LongArticle(PartialResult):
    def __init__(self, client, url, word_count):
        super().__init__(client)
        self.url = url
        self.word_count = word_count

    def to_tlv(self):
        return serialize_result(
            TypeResult.LONG_ARTICLE,
            [
                (FieldType.CLIENT_ID, self.client),
                (FieldType.URL, self.url),
                (FieldType.WORD_COUNT, self.word_count),
            ],
        )

    @staticmethod
    def from_bytes(data):
        values = dict(deserialize_result(data, TypeResult.LONG_ARTICLE))
        try:
            return LongArticle(
                values[FieldType.CLIENT_ID],
                values[FieldType.URL],
                values[FieldType.WORD_COUNT],
            )
        except KeyError as error:
            raise ValueError("Missing required fields for LongArticle") from error


class ClientAborted(PartialResult):
    """El gateway dio por perdido al cliente: cada etapa descarta su estado y reenvía.

    Circula como token igual que EofResult (ver `seen` ahí)."""

    def __init__(self, client, seen=()):
        super().__init__(client)
        self.seen = set(seen)

    def to_tlv(self):
        fields = [(FieldType.CLIENT_ID, self.client)]
        fields.extend((FieldType.REPLICA_ID, replica_id) for replica_id in self.seen)
        return serialize_result(TypeResult.CLIENT_ABORTED, fields)

    @staticmethod
    def from_bytes(data):
        fields = deserialize_result(data, TypeResult.CLIENT_ABORTED)
        seen = [
            value for field_type, value in fields if field_type == FieldType.REPLICA_ID
        ]
        return ClientAborted(dict(fields)[FieldType.CLIENT_ID], seen)


class CleanedWords(PartialResult):
    def __init__(self, client, in_language, url, year, words):
        super().__init__(client)
        self.in_language = in_language
        self.url = url
        self.year = year
        self.words = words

    def to_tlv(self):
        fields = [
            (FieldType.CLIENT_ID, self.client),
            (FieldType.IN_LANGUAGE, self.in_language),
            (FieldType.URL, self.url),
            (FieldType.YEAR, self.year),
        ]
        fields.extend((FieldType.WORD, word) for word in self.words)
        return serialize_result(TypeResult.CLEANED_WORDS, fields)

    @staticmethod
    def from_bytes(data):
        fields = deserialize_result(data, TypeResult.CLEANED_WORDS)
        values = dict(fields)
        words = [value for field_type, value in fields if field_type == FieldType.WORD]
        try:
            return CleanedWords(
                values[FieldType.CLIENT_ID],
                values[FieldType.IN_LANGUAGE],
                values[FieldType.URL],
                values[FieldType.YEAR],
                words,
            )
        except KeyError as error:
            raise ValueError("Missing required fields for CleanedWords") from error


class WordCount(PartialResult):
    def __init__(self, client, word, count, lang=None):
        super().__init__(client)
        self.word = word
        self.count = count
        self.lang = lang if lang is not None else {"en": 0, "fr": 0}

    def to_tlv(self):
        return serialize_result(
            TypeResult.WORD_COUNT,
            [
                (FieldType.CLIENT_ID, self.client),
                (FieldType.WORD, self.word),
                (FieldType.COUNT, self.count),
                (FieldType.EN_COUNT, self.lang.get("en", 0)),
                (FieldType.FR_COUNT, self.lang.get("fr", 0)),
            ],
        )

    @staticmethod
    def from_bytes(data):
        values = dict(deserialize_result(data, TypeResult.WORD_COUNT))
        try:
            return WordCount(
                values[FieldType.CLIENT_ID],
                values[FieldType.WORD],
                values[FieldType.COUNT],
                {"en": values[FieldType.EN_COUNT], "fr": values[FieldType.FR_COUNT]},
            )
        except KeyError as error:
            raise ValueError("Missing required fields for WordCount") from error

    def __add__(self, other):
        if not isinstance(other, WordCount):
            return NotImplemented
        if self.client != other.client:
            raise ValueError("Cannot add WordCount objects with different clients")
        if self.word != other.word:
            raise ValueError("Cannot add WordCount objects with different words")
        new_lang = {
            "en": self.lang.get("en", 0) + other.lang.get("en", 0),
            "fr": self.lang.get("fr", 0) + other.lang.get("fr", 0),
        }
        return WordCount(self.client, self.word, self.count + other.count, new_lang)


class ArticleWordCount(PartialResult):
    def __init__(self, client, url, word_count, year):
        super().__init__(client)
        self.url = url
        self.word_count = word_count
        self.year = year

    def to_tlv(self):
        return serialize_result(
            TypeResult.ARTICLE_WORD_COUNT,
            [
                (FieldType.CLIENT_ID, self.client),
                (FieldType.URL, self.url),
                (FieldType.WORD_COUNT, self.word_count),
                (FieldType.YEAR, self.year),
            ],
        )

    @staticmethod
    def from_bytes(data):
        values = dict(deserialize_result(data, TypeResult.ARTICLE_WORD_COUNT))
        try:
            return ArticleWordCount(
                values[FieldType.CLIENT_ID],
                values[FieldType.URL],
                values[FieldType.WORD_COUNT],
                values[FieldType.YEAR],
            )
        except KeyError as error:
            raise ValueError("Missing required fields for ArticleWordCount") from error


RESULT_DESERIALIZERS = {
    TypeResult.EOF: EofResult.from_bytes,
    TypeResult.BATCH: BatchResult.from_bytes,
    TypeResult.ARTICLE: Article.from_bytes,
    TypeResult.BEFORE_2020_EN: Before2020En.from_bytes,
    TypeResult.SHARED_WORD: SharedWord.from_bytes,
    TypeResult.TOP_20: Top20.from_bytes,
    TypeResult.LONG_ARTICLE: LongArticle.from_bytes,
    TypeResult.CLEANED_WORDS: CleanedWords.from_bytes,
    TypeResult.WORD_COUNT: WordCount.from_bytes,
    TypeResult.ARTICLE_WORD_COUNT: ArticleWordCount.from_bytes,
    TypeResult.CLIENT_ABORTED: ClientAborted.from_bytes,
}


def from_bytes(data):
    if len(data) < TYPE_SIZE:
        raise ValueError("Result message is empty")
    result_type = TypeResult.from_bytes(data[:TYPE_SIZE])
    return RESULT_DESERIALIZERS[result_type](data)

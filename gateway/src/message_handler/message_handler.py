import ast
import json

from common.protocol import partial_results
from common.protocol.internal_protocol import TYPE_SIZE, TypeResult
from common.protocol.partial_results import (
    Article,
    Before2020En,
    EofResult,
    LongArticle,
    SHARED_EMITTER_ID,
    SharedWord,
    Top20,
)

REQUIRED_ARTICLE_FIELDS = {
    "abstract",
    "date_created",
    "date_modified",
    "in_language",
    "name",
    "url",
}


class MessageHandler:
    def __init__(self, client_id="client_1"):
        self.id = client_id

    def _parse_language(self, value):
        if isinstance(value, dict):
            return value.get("identifier")
        try:
            parsed = json.loads(value)
        except (json.JSONDecodeError, TypeError):
            try:
                parsed = ast.literal_eval(value)
            except (ValueError, SyntaxError, TypeError):
                return value
        return parsed.get("identifier") if isinstance(parsed, dict) else value

    def parse_article(self, fields) -> Article:
        raw = dict(fields)
        missing = REQUIRED_ARTICLE_FIELDS - raw.keys()
        if missing:
            raise ValueError(f"Missing required fields: {missing}")

        return Article(
            client=self.id,
            url=raw["url"],
            date_created=raw["date_created"],
            date_modified=raw["date_modified"],
            in_language=self._parse_language(raw["in_language"]),
            name=raw["name"],
            abstract=raw["abstract"],
        )

    def create_eof(self, total_batches: int) -> EofResult:
        return EofResult(
            client=self.id, emitter_id=SHARED_EMITTER_ID, emitted=total_batches
        )

    def process_pipeline_message(
        self, message: bytes
    ) -> tuple[int | None, list[str], bool]:
        if len(message) < TYPE_SIZE:
            raise ValueError("Pipeline message is empty")

        result_type = TypeResult.from_bytes(message[:TYPE_SIZE])
        deserializers = {
            TypeResult.EOF: EofResult.from_bytes,
            TypeResult.BEFORE_2020_EN: Before2020En.from_bytes,
            TypeResult.SHARED_WORD: SharedWord.from_bytes,
            TypeResult.TOP_20: Top20.from_bytes,
            TypeResult.LONG_ARTICLE: LongArticle.from_bytes,
        }
        deserializer = deserializers.get(result_type)
        if deserializer is None:
            raise ValueError(f"Unsupported pipeline result type: {result_type.name}")

        result = deserializer(message)
        if result_type == TypeResult.EOF:
            return None, [], True
        if result_type == TypeResult.BEFORE_2020_EN:
            return 1, [result.url, result.date_modified], False
        if result_type == TypeResult.SHARED_WORD:
            return 3, [result.word], False
        if result_type == TypeResult.TOP_20:
            return 4, [result.word, str(result.count)], False
        if result_type == TypeResult.LONG_ARTICLE:
            return 5, [result.url, str(result.word_count)], False

        raise ValueError(f"Unsupported pipeline result type: {result_type.name}")

    def process_pipeline_messages(
        self, message: bytes
    ) -> list[tuple[int | None, list[str], bool]]:
        result = partial_results.from_bytes(message)
        if isinstance(result, partial_results.BatchResult):
            return [
                self.process_pipeline_message(item.to_tlv()) for item in result.results
            ]
        return [self.process_pipeline_message(message)]

    def serialize_article(self, fields: list[str]) -> bytes:
        return self.parse_article(fields).to_tlv()

    def serialize_eof(self) -> bytes:
        return self.create_eof().to_tlv()

    def deserialize_result_message(self, data: bytes):
        result = partial_results.from_bytes(data)
        if result.client != self.id:
            return None
        return result

    def matches_client_id(self, data: bytes) -> bool:
        try:
            client_id = partial_results.PartialResult.extract_client_id(data)
            return client_id == self.id
        except ValueError as e:
            raise ValueError(f"Failed to extract client ID from data: {e}") from e

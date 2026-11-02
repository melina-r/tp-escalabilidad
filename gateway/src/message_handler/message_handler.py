from uuid import uuid4

from common.protocol import partial_results
from common.protocol.partial_results import Article, EofResult

ARTICLE_FIELD_COUNT = 6


class MessageHandler:
    def __init__(self):
        self.id = str(uuid4())

    def serialize_article(self, fields: list[str]) -> bytes:
        if len(fields) != ARTICLE_FIELD_COUNT:
            raise ValueError(
                f"Expected {ARTICLE_FIELD_COUNT} article fields, got {len(fields)}"
            )

        abstract, date_created, date_modified, in_language, name, url = fields
        article = Article(
            client=self.id,
            url=url,
            date_created=date_created,
            date_modified=date_modified,
            in_language=in_language,
            name=name,
            abstract=abstract,
        )
        return article.to_tlv()

    def serialize_eof(self) -> bytes:
        return EofResult(client=self.id).to_tlv()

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

from uuid import uuid4

from common.protocol import internal_protocol
from common.protocol import partial_results
from common.protocol.internal_protocol2 import FieldType, TypeResult
from common.protocol.partial_results import Article, EofResult, PartialResult

# ARTICLE_COLS = ["abstract", "date_created", "date_modified", "in_language", "name", "url"]
ARTICLE_FIELD_ORDER = [
    FieldType.ABSTRACT,
    FieldType.DATE_CREATED,
    FieldType.DATE_MODIFIED,
    FieldType.IN_LANGUAGE,
    FieldType.NAME,
    FieldType.URL,
]


class MessageHandler:
    def __init__(self):
        self.id = str(uuid4())

    def serialize_article(self, fields: list[str]) -> bytes:
        # Orden: url, date_created, date_modified, in_language, name, abstract
        url, date_created, date_modified, in_language, name, abstract = fields
        article = Article(
            client=self.id,
            url=url,
            date_created=date_created,
            date_modified=date_modified,
            in_language=in_language,
            name=name,
            abstract=abstract
        )
        return article.to_tlv()

    def serialize_eof(self) -> bytes:
        return EofResult(client=self.id).to_tlv()

    def matches_client_id(self, data: bytes) -> bool:
        try:
            client_id = partial_results.PartialResult.extract_client_id(data)
            return client_id == self.id
        except ValueError as e:
            raise ValueError(f"Failed to extract client ID from data: {e}") from e


from uuid import uuid4

from common.article import ArticleFieldType
from common.protocol import internal_protocol
from common.protocol.internal_protocol import ARTICLE_FIELD_ORDER

class MessageHandler:
    def __init__(self):
        self.id = str(uuid4())

    def serialize_data_message(self, message):
        # message: Article
        tagged = [
            self.id,
            (ArticleFieldType.URL, message.url),
            (ArticleFieldType.NAME, message.name),
            (ArticleFieldType.IN_LANGUAGE, message.in_language),
            (ArticleFieldType.DATE_CREATED, message.date_created),
            (ArticleFieldType.DATE_MODIFIED, message.date_modified),
            (ArticleFieldType.ABSTRACT, message.abstract),
        ]
        return internal_protocol.serialize(tagged)

    def serialize_eof_message(self, message):
        return internal_protocol.serialize([self.id])

    def deserialize_result_message(self, message):
        uuid, rows = internal_protocol.deserialize_result_message(message)
        if uuid != self.id:
            return None
        return rows
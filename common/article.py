from enum import Enum


class Article:
    def __init__(self, abstract, date_created, date_modified, in_language, name, url):
        self.abstract = abstract
        self.date_created = date_created
        self.date_modified = date_modified
        self.in_language = in_language
        self.name = name
        self.url = url

    @staticmethod
    def __from_dict__(data):
        return Article(
            abstract=data.get("abstract", ""),
            date_created=data.get("date_created", ""),
            date_modified=data.get("date_modified", ""),
            in_language=data.get("in_language", ""),
            name=data.get("name", ""),
            url=data.get("url", "")
        )

    def __to_dict__(self):
        return {
            "abstract": self.abstract,
            "date_created": self.date_created,
            "date_modified": self.date_modified,
            "in_language": self.in_language,
            "name": self.name,
            "url": self.url,
        }

class ArticleFieldType(Enum):
    ABSTRACT = 1
    DATE_CREATED = 2
    DATE_MODIFIED = 3
    IN_LANGUAGE = 4
    NAME = 5
    URL = 6

    @staticmethod
    def to_field_type(field_name):
        if field_name == "abstract":
            return ArticleFieldType.ABSTRACT
        elif field_name == "date_created":
            return ArticleFieldType.DATE_CREATED
        elif field_name == "date_modified":
            return ArticleFieldType.DATE_MODIFIED
        elif field_name == "in_language":
            return ArticleFieldType.IN_LANGUAGE
        elif field_name == "name":
            return ArticleFieldType.NAME
        elif field_name == "url":
            return ArticleFieldType.URL
        else:
            raise ValueError(f"Unknown field name: {field_name}")

    def from_field_type(field_type):
        if field_type == ArticleFieldType.ABSTRACT:
            return "abstract"
        elif field_type == ArticleFieldType.DATE_CREATED:
            return "date_created"
        elif field_type == ArticleFieldType.DATE_MODIFIED:
            return "date_modified"
        elif field_type == ArticleFieldType.IN_LANGUAGE:
            return "in_language"
        elif field_type == ArticleFieldType.NAME:
            return "name"
        elif field_type == ArticleFieldType.URL:
            return "url"
        else:
            raise ValueError(f"Unknown field type: {field_type}")

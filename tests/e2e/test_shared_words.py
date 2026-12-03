"""

Este test verifica el flujo completo de la consulta 3:
- Listado de palabras únicas compartidas entre cualquier artículo escrito en inglés y  cualquier artículo escrito en francés.

El flujo esperado es:
1. El gateway recibe un artículo y lo envía al worker YearFilter.
2. El worker YearFilter lo reenvía al worker WordCleaner.
3. El worker WordCleaner elimina stopwords, parsea a minúsculas y separa las palabras. Luego, envía un struct CleanedWords con la lista de palabras al worker WordCounter.
4. El worker WordCounter cuenta las palabras y envía un struct WordCount con la cantidad de apariciones de cada palabra y el idioma en el que fue encontrada al worker CountAggregation.
5. El worker CountAggregation acumula la cantidad de apariciones por palabra y por idioma. Al recibir el EofResult y todos los batches que promete, emite un struct WordCount por cada palabra contada al worker Join.
6. El worker Join recibe los WordCount de CountAggregation y genera un struct SharedWords con las palabras compartidas entre artículos en inglés y francés. Luego, envía este struct al gateway.

Como ejecutar el test:
docker compose up -d --build
python -m pytest tests/e2e/test_shared_words.py -v
docker compose down
"""

import socket
import uuid

from common.protocol import external_protocol as ext

ARTICLE_COLS = ["abstract", "date_created", "date_modified", "in_language", "name", "url"]


def test_shared_words():
    articles = [
        [
            "The hotel has an apple.",
            "2019-01-01",
            "2020-06-11 11:02:31",
            "en",
            "English article",
            "https://example.com/en",
        ],
        [
            "L'hotel a un croissant.",
            "2019-01-01",
            "2020-06-11 11:02:31",
            "fr",
            "French article",
            "https://example.com/fr",
        ],
    ]
    articles = [list(zip(ARTICLE_COLS, a)) for a in articles]

    results = []

    with socket.create_connection(("localhost", 8080), timeout=10) as client:
        ext.client_hello(client, str(uuid.uuid4()))
        for seq, article in enumerate(articles):
            ext.send_msg(client, ext.MsgType.ARTICLE_BATCH, seq, [article])

        ext.send_msg(client, ext.MsgType.END_OF_UPLOAD, len(articles))

        ack_msg = []

        while True:
            message_type, body = ext.recv_msg(client)

            if message_type == ext.MsgType.END_OF_RECORDS:
                break

            if message_type == ext.MsgType.ACK:
                ack_msg.append((message_type, body))
                continue

            for query_id, fields in ext.result_rows(message_type, body):
                if query_id == 3:
                    results.append(fields[0])

    assert len(ack_msg) == len(articles) + 1  # +1 for END_OF_UPLOAD
    assert results == ["hotel"]

"""

Este test verifica el flujo completo de la consulta 3:
Url y cantidad de palabras de abstract para los artículos escritos a partir del 2021 cuya  cantidad de palabras en el abstract sea superior al promedio de palabras de abstract de  todos los artículos escritos hasta el 2020 inclusive. Se aplica el mismo criterio para contabilizar palabras que la query anterior.

El flujo esperado es:
1. El gateway recibe un artículo y lo envía al worker YearFilter.
2. El worker YearFilter lo reenvía al worker WordCleaner.
3. El worker WordCleaner elimina stopwords, parsea a minúsculas y separa las palabras. Luego, envía un struct CleanedWords con la lista de palabras al worker ArticleWordCounter.
4. El worker ArticleWordCounter acumula la cantidad de palabras por artículo y envía un struct ArticleWordCoun con la cantidad de palabras al worker MeanAggregation.
5. Si el artículo es del 2020 o anterior, el worker MeanAggregation acumula la cantidad de palabras y la cantidad de artículos. Al recibir el EofResult y todos los batches que promete, emite un struct LongArticles por cada artículo creado a partir del 2021 cuya cantidad de palabras en el abstract sea superior al promedio de palabras de abstract de todos los artículos escritos hasta el 2020 inclusive. Luego, envía este struct al gateway.

Como ejecutar el test:
docker compose up -d --build
python -m pytest tests/e2e/test_long_articles.py -v
docker compose down

"""

import socket
import uuid

from common.protocol import external_protocol as ext

ARTICLE_COLS = ["abstract", "date_created", "date_modified", "in_language", "name", "url"]


def test_long_articles():
    articles = [
        [
            "alpha beta",
            "2019-01-01",
            "2020-06-11 11:02:31",
            "en",
            "Short historical article",
            "https://example.com/historical-short",
        ],
        [
            "gamma delta epsilon zeta",
            "2019-01-01",
            "2020-06-12 11:02:31",
            "en",
            "Long historical article",
            "https://example.com/historical-long",
        ],
        [
            "one two three four",
            "2021-01-01",
            "2021-06-11 11:02:31",
            "en",
            "Long recent article",
            "https://example.com/recent-long",
        ],
        [
            "eight nine",
            "2021-01-01",
            "2021-06-13 11:02:31",
            "en",
            "Short recent article",
            "https://example.com/recent-short",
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
                if query_id == 5:
                    results.append([fields[0], int(fields[1])])

    assert len(ack_msg) == len(articles) + 1  # +1 for END_OF_UPLOAD
    assert results == [["https://example.com/recent-long", 4]]

"""

Este test verifica el flujo completo de la consulta 1:
Url y fecha de modificación para artículos escritos en inglés hasta 2020 inclusive.

El flujo esperado es:
1. El gateway recibe un artículo y lo envía al worker YearFilter.
2. El worker YearFilter chequea si el artículo es en inglés y si su fecha de modificación es hasta 2020 inclusive. Si cumple con estas condiciones, envía un struct Before2020En con la url y la fecha de modificación a la cola de salida. Además, reenvía el artículo y el EofResult a la siguiente etapa del pipeline.
3. El gateway recibe el struct Before2020En con la url y fecha de moficación del artículo correspondiente.

Como ejecutar el test:
docker compose up -d --build
python -m pytest tests/e2e/test_before_2020_en.py -v
docker compose down

"""

import socket
import uuid

from common.protocol import external_protocol as ext

ARTICLE_COLS = ["abstract", "date_created", "date_modified", "in_language", "name", "url"]

def test_before_2020_en():
    articles = [
        # Debe aparecer
        list(zip(ARTICLE_COLS, [
            "An article abstract", "2019-01-01", "2020-06-11 11:02:31",
            "en", "English article", "https://example.com/valid",
        ])),
        # No debe aparecer: año posterior a 2020
        list(zip(ARTICLE_COLS, [
            "Another article abstract", "2021-01-01", "2021-06-11 11:02:31",
            "en", "Recent article", "https://example.com/too-new",
        ])),
        # No debe aparecer: idioma incorrecto
        list(zip(ARTICLE_COLS, [
            "Un resumen", "2019-01-01", "2019-06-11 11:02:31",
            "es", "Artículo en español", "https://example.com/wrong-language",
        ])),
    ]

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
                if query_id == 1:
                    results.append(fields)

    assert len(ack_msg) == len(articles) + 1  # +1 for END_OF_UPLOAD

    assert results == [["https://example.com/valid", "2020-06-11 11:02:31"]]

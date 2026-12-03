"""
E2E: dos clientes simultáneos contra el gateway.

Verifica que el gateway atiende más de un cliente a la vez y que el
dispatcher demultiplexa por client_id: cada cliente recibe sólo los
resultados de su propia sesión.

- Cliente A: mismo dataset que test_shared_words (espera q3 = "hotel")
- Cliente B: mismo dataset que test_top_20 (espera q4 = word1..word20)

Como ejecutar:
docker compose up -d --build
python -m pytest tests/e2e/test_concurrent_clients.py -v
"""

import socket
import uuid
import threading

from common.protocol import external_protocol as ext

ARTICLE_COLS = ["abstract", "date_created", "date_modified", "in_language", "name", "url"]


def _run_client(articles, out):
    """Corre una sesión completa: manda articles, junta resultados hasta END_OF_RECORDS."""
    rows = []
    with socket.create_connection(("localhost", 8080), timeout=10) as client:
        ext.client_hello(client, str(uuid.uuid4()))
        for seq, article in enumerate(articles):
            ext.send_msg(client, ext.MsgType.ARTICLE_BATCH, seq, [article])
        ext.send_msg(client, ext.MsgType.END_OF_UPLOAD, len(articles))
        while True:
            message_type, body = ext.recv_msg(client)
            if message_type == ext.MsgType.END_OF_RECORDS:
                break
            if message_type == ext.MsgType.ACK:
                continue
            for query_id, fields in ext.result_rows(message_type, body):
                rows.append((query_id, fields))
    out.append(rows)


def test_concurrent_clients():
    # Cliente A: dataset de shared_words (un en + un fr)
    articles_a = [
        ["The hotel has an apple.", "2019-01-01", "2020-06-11 11:02:31",
         "en", "English article", "https://example.com/en"],
        ["L'hotel a un croissant.", "2019-01-01", "2020-06-11 11:02:31",
         "fr", "French article", "https://example.com/fr"],
    ]
    # Cliente B: dataset de top_20 (21 artículos, word1..word21)
    common_words = [f"word{i}" for i in range(1, 22)]
    abstracts = [" ".join(common_words[:i]) for i in range(21)]
    articles_b = [
        [abstracts[i], "2019-01-01", "2020-06-11 11:02:31",
         "en", f"Article {i}", f"https://example.com/article{i}"]
        for i in range(21)
    ]
    articles_a = [list(zip(ARTICLE_COLS, a)) for a in articles_a]
    articles_b = [list(zip(ARTICLE_COLS, a)) for a in articles_b]

    out_a, out_b = [], []
    t_a = threading.Thread(target=_run_client, args=(articles_a, out_a))
    t_b = threading.Thread(target=_run_client, args=(articles_b, out_b))
    t_a.start()
    t_b.start()
    t_a.join(timeout=30)
    t_b.join(timeout=30)
    assert not t_a.is_alive() and not t_b.is_alive(), \
        "un cliente quedó colgado esperando resultados"

    rows_a, rows_b = out_a[0], out_b[0]
    q3_a = {f[0] for q, f in rows_a if q == 3}
    q4_a = {f[0] for q, f in rows_a if q == 4}
    q3_b = {f[0] for q, f in rows_b if q == 3}
    q4_b = [f[0] for q, f in rows_b if q == 4]

    # A: comparte "hotel" entre en y fr; su top20 son sus 3 palabras
    assert q3_a == {"hotel"}
    assert q4_a == {"hotel", "apple", "croissant"}
    # B: sin fr -> sin compartidas; top20 ordenado por frecuencia
    assert q3_b == set()
    assert q4_b == [f"word{i}" for i in range(1, 21)]
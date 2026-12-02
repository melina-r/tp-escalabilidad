import os
import logging
import json
import csv
import glob
import queue
import socket
import signal
import threading
import uuid
from contextlib import ExitStack
import pyarrow.parquet as pq

from common.protocol import external_protocol as ext
from common.utils.logger import setup_logging

INPUT_FILE = os.environ.get("INPUT_FILE", "/app/datasets/wikipedia_articles_small.parquet")
OUTPUT_DIR = os.environ.get("OUTPUT_DIR", "/output")
SERVER_HOST = os.environ.get("SERVER_HOST", "gateway")
SERVER_PORT = int(os.environ.get("SERVER_PORT", 8080))

OUTPUTS = {
    1: ("urls_before_2020_en.csv", ["url", "date_modified"]),
    3: ("shared_words.csv", ["word"]),
    4: ("top_words.csv", ["word", "count"]),
    5: ("long_articles.csv", ["url", "word_count"]),
}
RESULT_LOG_EVERY = int(os.environ.get("RESULT_LOG_EVERY", 100))


def derive_client_id():
    """uuid v5 (str) que identifica a este cliente. Tiene que ser determinístico:
    tras una caída el cliente lo recalcula igual y el gateway lo reconoce.
    El name es CLIENT_NAME o, si no está, el hostname."""
    name = os.environ.get("CLIENT_NAME", socket.gethostname())
    return str(uuid.uuid5(uuid.NAMESPACE_DNS, name))


class Client:

    def __init__(self):
        self.closed = False
        self.server_socket = None
        self.client_id = None
        self.batch_size = None
        self._sender_error = None
        self._receiver_error = None
        self._ack_queue = queue.Queue()
        self._signal_handlers = {
            signal.SIGTERM: signal.signal(signal.SIGTERM, self.handle_signal),
            signal.SIGINT: signal.signal(signal.SIGINT, self.handle_signal),
        }

    def handle_signal(self, signum, frame):
        logging.info("Received %s signal", signal.Signals(signum).name)
        self.closed = True
        self.disconnect()

    def connect(self, server_host, server_port):
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            self.server_socket.connect((server_host, server_port))
            self.client_id, self.batch_size = ext.client_hello(self.server_socket, derive_client_id())
        except Exception as e:
            self.disconnect()
            raise

    def disconnect(self):
        if self.server_socket is not None:
            server_socket = self.server_socket
            self.server_socket = None
            try:
                server_socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            finally:
                server_socket.close()

        for signum, previous_handler in self._signal_handlers.items():
            signal.signal(signum, previous_handler)
        self._signal_handlers.clear()

    def _send_and_wait(self, msg_type, *args):
        ext.send_msg(self.server_socket, msg_type, *args)
        msg_type, _ = self._ack_queue.get()
        if msg_type != ext.MsgType.ACK:
            raise TypeError("Expected an ACK message")

    def _serialize_value(self, value):
        if value is None:
            return ""
        if isinstance(value, str):
            return value
        if isinstance(value, (dict, list, tuple)):
            return json.dumps(value, ensure_ascii=False, default=str)
        return str(value)

    def _sender(self, input_path, error_event):
        if os.path.isdir(input_path):
            paths = sorted(glob.glob(os.path.join(input_path, "*.parquet")))
            total_gb = sum(os.path.getsize(p) for p in paths) / 1e9
            done_gb = 0.0
            logging.info("Dataset: %d archivos, %.2f GB", len(paths), total_gb)
        else:
            paths = [input_path]
            total_gb = os.path.getsize(paths[0]) / 1e9
            done_gb = 0.0
            logging.info("Dataset: 1 archivo, %.2f GB", total_gb)
        logging.info("Sending article records")
        try:
            if os.path.isdir(input_path):
                paths = sorted(glob.glob(os.path.join(input_path, "*.parquet")))
            else:
                paths = [input_path]

            seq = 0
            for i, path in enumerate(paths, 1):
                logging.info(f"Processing {path}")
                done_gb += os.path.getsize(path) / 1e9
                logging.info("[%d/%d] %.2f/%.2f GB (%.0f%%)", i, len(paths), done_gb, total_gb, done_gb / total_gb * 100)
                parquet_file = pq.ParquetFile(path)
                for record_batch in parquet_file.iter_batches(
                    batch_size=self.batch_size,
                ):
                    if error_event.is_set():
                        return
                    batch = [
                        [(k, self._serialize_value(v)) for k, v in row.items()]
                        for row in record_batch.to_pylist()
                    ]
                    self._send_and_wait(ext.MsgType.ARTICLE_BATCH, seq, batch)
                    seq += 1

            ext.send_msg(self.server_socket, ext.MsgType.END_OF_RECORDS)
            msg_type, _ = self._ack_queue.get()
            if msg_type != ext.MsgType.ACK:
                raise TypeError("Expected an ACK message")
        except Exception as e:
            error_event.set()
            self._sender_error = e

    def _receiver(self, error_event):
        logging.info("Receiving results")
        try:
            os.makedirs(OUTPUT_DIR, exist_ok=True)
            with ExitStack() as stack:
                writers = {}
                for query_id, (filename, header) in OUTPUTS.items():
                    path = os.path.join(OUTPUT_DIR, filename)
                    csvfile = stack.enter_context(
                        open(path, "w", newline="", encoding="utf-8")
                    )
                    writer = csv.writer(csvfile, delimiter=",", quotechar='"')
                    writer.writerow(header)
                    writers[query_id] = writer

                counts = {query_id: 0 for query_id in OUTPUTS}
                received = 0
                next_progress_log = RESULT_LOG_EVERY

                while not error_event.is_set():
                    msg_type, body = ext.recv_msg(self.server_socket)

                    if msg_type == ext.MsgType.ACK:
                        self._ack_queue.put((msg_type, body))
                        continue

                    if msg_type == ext.MsgType.END_OF_RECORDS:
                        logging.info(
                            "Received all results (%d). Per query: %s", received, counts
                        )
                        return

                    results = ext.result_rows(msg_type, body)
                    for query_id, fields in results:
                        if query_id not in writers:
                            raise ValueError(f"Unknown query ID: {query_id}")
                        writers[query_id].writerow(fields)
                        counts[query_id] += 1

                    # Loguear por fila bloquea el receptor si stdout va más lento
                    # que la red (docker compose adjunto): logueamos progreso.
                    received += len(results)
                    if received >= next_progress_log:
                        logging.info("Received %d results so far", received)
                        next_progress_log += RESULT_LOG_EVERY
        except Exception as e:
            error_event.set()
            self._receiver_error = e
            logging.exception("Error receiving results from server")

    def run(self, input_file):
        error_event = threading.Event()
        sender_thread = threading.Thread(
            target=self._sender,
            args=(input_file, error_event),
            daemon=True,
        )
        receiver_thread = threading.Thread(
            target=self._receiver,
            args=(error_event,),
            daemon=True,
        )
        sender_thread.start()
        receiver_thread.start()
        sender_thread.join()
        receiver_thread.join()

        if self._sender_error is not None:
            raise self._sender_error
        if self._receiver_error is not None:
            raise self._receiver_error


def main() -> int:
    setup_logging()
    client = Client()

    try:
        client.connect(SERVER_HOST, SERVER_PORT)
        client.run(INPUT_FILE)
    except socket.error:
        if not client.closed:
            logging.error("The connection with the server was lost")
            return 1
    except Exception as e:
        logging.error(e)
        return 2
    finally:
        client.disconnect()

    return 0


if __name__ == "__main__":
    main()

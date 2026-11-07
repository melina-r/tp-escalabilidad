import csv
import logging
import os
import queue
import signal
import socket
import threading
from contextlib import ExitStack

from src.parser import cleanup_dataset

from common.protocol import external_protocol as ext
from common.utils.logger import setup_logging

INPUT_FILE = os.environ.get("INPUT_FILE", "/app/datasets/wikipedia_small.parquet")
OUTPUT_DIR = os.environ.get("OUTPUT_DIR", "/output")
SERVER_HOST = os.environ.get("SERVER_HOST", "gateway")
SERVER_PORT = int(os.environ.get("SERVER_PORT", 8080))

# El orden tiene que coincidir con ARTICLE_FIELD_ORDER del protocolo interno.
# TODO: ajustar a las columnas reales del dataset.
ARTICLE_COLS = ["abstract", "date_created", "date_modified", "in_language", "name", "url"]
OUTPUTS = {
    1: ("urls_before_2020_en.csv", ["url", "date_modified"]),
    3: ("shared_words.csv", ["word"]),
    4: ("top_words.csv", ["word", "count"]),
    5: ("long_articles.csv", ["url", "word_count"]),
}
CLIENT_BATCH_SIZE = int(os.environ.get("CLIENT_BATCH_SIZE", 100))

setup_logging()

class Client:

    def __init__(self):
        self.closed = False
        self.server_socket = None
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

    def _sender(self, input_file, error_event):
        logging.info("Sending articles from %s", input_file)
        cleaned_file = cleanup_dataset(input_file)
        batch_count = 0
        try:
            with open(cleaned_file) as csvfile:
                csv_reader = csv.DictReader(csvfile)
                batch = []
                for row in csv_reader:
                    if error_event.is_set():
                        return
                    missing_columns = [
                        column for column in ARTICLE_COLS if column not in row
                    ]
                    if missing_columns:
                        raise ValueError(
                            f"Input CSV is missing columns: {', '.join(missing_columns)}"
                        )
                    fields = [row[c] for c in ARTICLE_COLS]
                    batch.append(fields)
                    if len(batch) >= CLIENT_BATCH_SIZE:
                        batch_count += 1
                        logging.info("Sending batch of %d articles (Batch %d)", len(batch), batch_count)
                        self._send_and_wait(ext.MsgType.ARTICLE_BATCH, batch)
                        batch = []

            if batch:
                logging.info("Sending final batch of %d articles", len(batch))
                self._send_and_wait(ext.MsgType.ARTICLE_BATCH, batch)
                batch = []
            ext.send_msg(self.server_socket, ext.MsgType.END_OF_RECORDS)
            msg_type, _ = self._ack_queue.get()
            if msg_type != ext.MsgType.ACK:
                raise TypeError("Expected an ACK message")
        except Exception as e:
            error_event.set()
            self._sender_error = e

    def _receiver(self, error_event):
        logging.info("Receiving results")
        result_count = {f"{query_id}": 0 for query_id in OUTPUTS}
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

                while not error_event.is_set():
                    msg_type, body = ext.recv_msg(self.server_socket)

                    if msg_type == ext.MsgType.ACK:
                        self._ack_queue.put((msg_type, body))
                        continue

                    if msg_type == ext.MsgType.END_OF_RECORDS:
                        return

                    results = []
                    if msg_type == ext.MsgType.RESULT_BATCH:
                        results_status = ", ".join(f"{query}: {count}" for query, count in result_count.items())
                        logging.info(f"Received results: {results_status}")
                        results = body
                    elif msg_type == ext.MsgType.RESULT:
                        logging.info("Received RESULT message")
                        results = [body]
                    else:
                        raise TypeError("Expected a RESULT or RESULT_BATCH message")

                    for query_id, fields in results:
                        if query_id not in writers:
                            raise ValueError(f"Unknown query ID: {query_id}")
                        result_count[query_id] += 1
                        writers[query_id].writerow(fields)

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
    logging.basicConfig(level=logging.INFO)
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

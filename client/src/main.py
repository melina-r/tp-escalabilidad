import os
import logging
import csv
import socket
import signal
from contextlib import ExitStack

from common.protocol import external_protocol as ext

INPUT_FILE = os.environ.get("INPUT_FILE", "/app/dataset/input.csv")
SERVER_HOST = os.environ.get("SERVER_HOST", "gateway")
SERVER_PORT = int(os.environ.get("SERVER_PORT", 8080))

# El orden tiene que coincidir con ARTICLE_FIELD_ORDER del protocolo interno.
# TODO: ajustar a las columnas reales del dataset.
ARTICLE_COLS = ["abstract", "date_created", "date_modified", "in_language", "name", "url"]
OUTPUTS = {
    1: ("/output/urls_before_2020_en.csv", ["url", "date_modified"]),
    3: ("/output/shared_words.csv", ["word"]),
    4: ("/output/top_words.csv", ["word", "count"]),
    5: ("/output/long_articles.csv", ["url", "word_count"]),
}


class Client:

    def __init__(self):
        self.closed = False
        self.server_socket = None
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
        except Exception:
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

    def send_article_records(self, input_file):
        logging.info("Sending article records")
        with open(input_file, newline="") as csvfile:
            csv_reader = csv.DictReader(csvfile)
            for row in csv_reader:
                missing_columns = [column for column in ARTICLE_COLS if column not in row]
                if missing_columns:
                    raise ValueError(
                        f"Input CSV is missing columns: {', '.join(missing_columns)}"
                    )
                fields = [row[c] for c in ARTICLE_COLS]
                ext.send_msg(
                    self.server_socket,
                    ext.MsgType.ARTICLE,
                    fields,
                )
                msg_type, _ = ext.recv_msg(self.server_socket)
                if msg_type != ext.MsgType.ACK:
                    raise TypeError("Expected an ACK message")

        ext.send_msg(self.server_socket, ext.MsgType.END_OF_RECORDS)
        msg_type, _ = ext.recv_msg(self.server_socket)
        if msg_type != ext.MsgType.ACK:
            raise TypeError("Expected an ACK message")

    def recv_results(self):
        logging.info("Receiving results")
        with ExitStack() as stack:
            writers = {}
            for query_id, (path, header) in OUTPUTS.items():
                csvfile = stack.enter_context(open(path, "w", newline=""))
                writer = csv.writer(csvfile, delimiter=",", quotechar='"')
                writer.writerow(header)
                writers[query_id] = writer

            while True:
                msg_type, body = ext.recv_msg(self.server_socket)
                if msg_type == ext.MsgType.END_OF_RECORDS:
                    return
                if msg_type != ext.MsgType.RESULT:
                    raise TypeError("Expected a RESULT message")
                query_id, fields = body
                if query_id not in writers:
                    raise ValueError(f"Unknown query ID: {query_id}")
                writers[query_id].writerow(fields)


def main() -> int:
    logging.basicConfig(level=logging.INFO)
    client = Client()

    try:
        client.connect(SERVER_HOST, SERVER_PORT)
        client.send_article_records(INPUT_FILE)
        client.recv_results()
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

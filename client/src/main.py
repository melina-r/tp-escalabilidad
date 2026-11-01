import csv
import logging
import os
import signal
import socket

from common.protocol import external_protocol as ext

INPUT_FILE = os.environ.get("INPUT_FILE", "/app/datasets/wikipedia_articles_small.csv")
OUTPUT_FILE = os.environ.get("OUTPUT_FILE", "/output/output.csv")
SERVER_HOST = os.environ.get("SERVER_HOST", "gateway")
SERVER_PORT = int(os.environ.get("SERVER_PORT", 8080))

# El orden tiene que coincidir con ARTICLE_FIELD_ORDER del protocolo interno.
# TODO: ajustar a las columnas reales del dataset.
# ,abstract,date_created,date_modified,in_language,name,url


class Client:

    def __init__(self):
        self.closed = False
        self.server_socket = None
        self._prev_sigterm_handler = signal.signal(signal.SIGTERM, self.handle_sigterm)

    def handle_sigterm(self, signum, frame):
        logging.info("Recieved SIGTERM signal")
        self.closed = True
        self.disconnect()

        if self._prev_sigterm_handler:
            self._prev_sigterm_handler(signum, frame)

    def connect(self, server_host, server_port):
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.connect((server_host, server_port))

    def disconnect(self):
        if self.server_socket:
            try:
                self.server_socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            self.server_socket.close()
            self.server_socket = None
            
    def send_article_records(self, input_file):
        logging.info("Sending article records")
        with open(input_file, newline="") as csvfile:
            csv_reader = csv.DictReader(csvfile)
            for row in csv_reader:
                ext.send_msg(
                    self.server_socket,
                    ext.MsgType.ARTICLE,
                    row,
                )
                ext.recv_msg(self.server_socket)

        ext.send_msg(self.server_socket, ext.MsgType.END_OF_RECORDS)
        ext.recv_msg(self.server_socket)

    def recv_results(self, output_file):
        logging.info("Receiving results")
        with open(output_file, "w") as csvfile:
            csv_writer = csv.writer(csvfile, delimiter=",", quotechar='"')
            while True:
                msg_type, rows = ext.recv_msg(self.server_socket)
                if msg_type != ext.MsgType.RESULT:
                    raise TypeError("Expected a RESULT message")
                for row in rows:
                    csv_writer.writerow([row])


def main() -> int:
    logging.basicConfig(level=logging.INFO)
    client = Client()

    try:
        client.connect(SERVER_HOST, SERVER_PORT)
        client.send_article_records(INPUT_FILE)
        client.recv_results(OUTPUT_FILE)
    except OSError:
        if not client.closed:
            logging.error("The connection with the server was lost")
            return 1
    except Exception as e:
        logging.error(e)
        return 2
    finally:
        if not client.closed:
            client.disconnect()

    return 0


if __name__ == "__main__":
    main()

import csv
import glob
import json
import logging
import os
import queue
import signal
import socket
import sys
import threading
import time
import uuid
from contextlib import ExitStack

import pyarrow.parquet as pq

from common.persistence import WAL, atomic_write
from common.persistence.utils import fsync_dir
from common.protocol import external_protocol as ext
from common.utils.logger import setup_logging

INPUT_FILE = os.environ.get(
    "INPUT_FILE", "/app/datasets/wikipedia_articles_small.parquet"
)
OUTPUT_DIR = os.environ.get("OUTPUT_DIR", "/output")
STATE_DIR = os.environ.get("STATE_DIR", "/state")
SERVER_HOST = os.environ.get("SERVER_HOST", "gateway")
SERVER_PORT = int(os.environ.get("SERVER_PORT", 8080))

OUTPUTS = {
    1: ("urls_before_2020_en.csv", ["url", "date_modified"]),
    3: ("shared_words.csv", ["word"]),
    4: ("top_words.csv", ["word", "count"]),
    5: ("long_articles.csv", ["url", "word_count"]),
}
RESULT_LOG_EVERY = int(os.environ.get("RESULT_LOG_EVERY", 100))
RECONNECT_DELAY = float(os.environ.get("RECONNECT_DELAY", 1))
CONNECT_TIMEOUT = float(os.environ.get("CONNECT_TIMEOUT", 10))

SEQ_SAVE_EVERY = int(os.environ.get("SEQ_SAVE_EVERY", 50))


class ConnectionLost(Exception):
    """Se cayó la conexión con el gateway: hay que reconectar."""


class RunState:
    """Estado durable de una ejecución, para retomarla si se cae el cliente.

    - run.json: identidad de la ejecución y avance del upload.
    - results.wal: batches de resultados recibidos. Cuántos hay es lo que se le
      informa al gateway al reconectar, por eso no se guarda aparte.

    El run_id se conserva entre caídas pero cambia en cada ejecución: los nodos
    descartan todo lo de un cliente que ya terminó."""

    def __init__(self, state_dir, input_file):
        self.run_path = os.path.join(state_dir, "run.json")
        self.wal_path = os.path.join(state_dir, "results.wal")
        self.wal = WAL(self.wal_path)
        os.makedirs(state_dir, exist_ok=True)
        try:
            with open(self.run_path, encoding="utf-8") as file:
                self.run = json.load(file)
        except FileNotFoundError:
            self.run = None
        if self.run is not None and self.run["input_file"] != input_file:
            logging.warning("La ejecución guardada es de otro dataset, se descarta")
            self.clear()
            self.run = None
        if self.run is None:
            # Un WAL sin run.json es resto de una ejecución ya cerrada.
            if os.path.exists(self.wal_path):
                os.remove(self.wal_path)
            self.run = {
                "run_id": str(uuid.uuid4()),
                "input_file": input_file,
                "batch_size": None,
                "next_seq": 0,
                "uploaded": False,
                "done": False,
            }
            self.save()
        else:
            logging.info("Retomando la ejecución %s", self.run["run_id"])

        self.wal.recover()
        self.received = sum(1 for _ in self.wal.replay())

    def save(self):
        atomic_write(self.run_path, json.dumps(self.run).encode("utf-8"))

    def add_results(self, results):
        """Agrega un batch de resultados al WAL y actualiza el contador de recibidos."""
        self.wal.append("", json.dumps(results).encode("utf-8"))
        self.wal.sync()
        self.received += 1

    def results(self):
        """Devuelve los resultados almacenados en el WAL como (query_id, fields)
        sin cargar todo en memoria. Se puede llamar varias veces, siempre devuelve lo mismo."""
        for _, payload in self.wal.replay():
            yield from json.loads(payload)

    def clear(self):
        """Borra todo el estado de la ejecución: run.json y results.wal. Se llama cuando
        el gateway confirma que olvidó la ejecución."""
        self.wal.close()
        # run.json primero: es el que hace que la ejecución exista.
        os.remove(self.run_path)
        fsync_dir(os.path.dirname(self.run_path))
        if os.path.exists(self.wal_path):
            os.remove(self.wal_path)


class Client:
    def __init__(self, state):
        self.state = state
        self.closed = False
        self.server_socket = None
        self._sender_error = None
        self._ack_queue = None
        self._signal_handlers = {
            signal.SIGTERM: signal.signal(signal.SIGTERM, self.handle_signal),
            signal.SIGINT: signal.signal(signal.SIGINT, self.handle_signal),
        }

    def handle_signal(self, signum, frame):
        logging.info("Received %s signal", signal.Signals(signum).name)
        self.closed = True
        self._shutdown()

    def _shutdown(self):
        """Desbloquea a quien esté usando el socket."""
        server_socket = self.server_socket
        if server_socket is not None:
            try:
                server_socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def _connect(self, done=False):
        """Conecta al servidor y se prepara para enviar datos."""
        run = self.state.run
        try:
            self.server_socket = socket.create_connection(
                (SERVER_HOST, SERVER_PORT), timeout=CONNECT_TIMEOUT
            )
            ext.enable_keepalive(self.server_socket)
            _, batch_size = ext.client_hello(
                self.server_socket, run["run_id"], self.state.received, done
            )
            self.server_socket.settimeout(None)
        except (OSError, EOFError) as e:
            raise ConnectionLost(f"connecting: {e!r}") from e
        if self.closed:  # la señal llegó antes de que hubiera un socket que cerrar
            raise ConnectionLost("shutdown")

        # Se fija en la primera conexión: con otro tamaño, el mismo seq
        # identificaría a otros artículos.
        if run["batch_size"] is None:
            run["batch_size"] = batch_size
            self.state.save()

    def _close_socket(self):
        if self.server_socket is not None:
            self.server_socket.close()
            self.server_socket = None

    def close(self):
        self._shutdown()
        self._close_socket()
        for signum, previous_handler in self._signal_handlers.items():
            signal.signal(signum, previous_handler)
        self._signal_handlers.clear()

    def _send_and_wait(self, msg_type, *args):
        """Envía un mensaje y espera el ACK. Si se cae la conexión, lanza ConnectionLost."""
        try:
            ext.send_msg(self.server_socket, msg_type, *args)
        except OSError as e:
            raise ConnectionLost(f"sending: {e!r}") from e
        if self._ack_queue.get() is None:
            raise ConnectionLost("waiting for ACK")

    def _serialize_value(self, value):
        """Serializa un valor de artículo para enviarlo al gateway. Se asegura de que sea
        un string UTF-8. Los dicts y listas se serializan como JSON."""
        if value is None:
            return ""
        if isinstance(value, str):
            return value
        if isinstance(value, (dict, list, tuple)):
            return json.dumps(value, ensure_ascii=False, default=str)
        return str(value)

    def _sender(self):
        """Sube los artículos al gateway. Se ejecuta en un hilo aparte para no bloquear
        la recepción de resultados. Si se cae la conexión, termina y lo maneja run()."""
        try:
            self._upload()
        except ConnectionLost:
            pass  # lo maneja run(): el receptor también ve la conexión caída
        except Exception as e:
            self._sender_error = e
        finally:
            if not self.state.run["uploaded"]:
                self._shutdown()

    def _upload(self):
        """Sube los artículos al gateway."""
        run = self.state.run
        if run["uploaded"]:
            return
        input_path = run["input_file"]
        if os.path.isdir(input_path):
            paths = sorted(glob.glob(os.path.join(input_path, "*.parquet")))
        else:
            paths = [input_path]
        total_gb = sum(os.path.getsize(path) for path in paths) / 1e9
        done_gb = 0.0
        logging.info("Dataset: %d archivos, %.2f GB", len(paths), total_gb)
        logging.info("Sending article records from batch %d", run["next_seq"])

        seq = 0
        for i, path in enumerate(paths, 1):
            logging.info(f"Processing {path}")
            done_gb += os.path.getsize(path) / 1e9
            logging.info(
                "[%d/%d] %.2f/%.2f GB (%.0f%%)",
                i,
                len(paths),
                done_gb,
                total_gb,
                done_gb / total_gb * 100,
            )
            parquet_file = pq.ParquetFile(path)
            for record_batch in parquet_file.iter_batches(batch_size=run["batch_size"]):
                if seq >= run["next_seq"]:
                    batch = [
                        [(k, self._serialize_value(v)) for k, v in row.items()]
                        for row in record_batch.to_pylist()
                    ]
                    self._send_and_wait(ext.MsgType.ARTICLE_BATCH, seq, batch)
                    run["next_seq"] = seq + 1
                    if run["next_seq"] % SEQ_SAVE_EVERY == 0:
                        self.state.save()
                seq += 1

        # seq = cantidad total de batches: el pipeline cierra al cliente cuando
        # cada etapa juntó esa cantidad.
        self._send_and_wait(ext.MsgType.END_OF_UPLOAD, seq)
        run["uploaded"] = True
        self.state.save()

    def _receive(self):
        """Guarda resultados hasta END_OF_RECORDS."""
        logging.info("Receiving results from batch %d", self.state.received)
        rows = 0
        next_progress_log = RESULT_LOG_EVERY
        while True:
            try:
                msg_type, body = ext.recv_msg(self.server_socket)
            except (OSError, EOFError) as e:
                raise ConnectionLost(f"receiving: {e!r}") from e

            if msg_type == ext.MsgType.ACK:
                self._ack_queue.put(msg_type)
                continue
            if msg_type == ext.MsgType.END_OF_RECORDS:
                return

            results = ext.result_rows(msg_type, body)
            for query_id, _ in results:
                if query_id not in OUTPUTS:
                    raise ValueError(f"Unknown query ID: {query_id}")
            self.state.add_results(results)

            rows += len(results)
            if rows >= next_progress_log:
                logging.info("Received %d results so far", rows)
                next_progress_log += RESULT_LOG_EVERY

    def _run_session(self):
        """Una conexión: sube lo que falte y recibe. Vuelve si llegó el final;
        si no, lanza la causa."""
        self._ack_queue = queue.Queue()
        self._sender_error = None
        self._connect()
        sender = threading.Thread(target=self._sender, daemon=True)
        sender.start()
        try:
            self._receive()
        finally:
            self._ack_queue.put(None)
            self._shutdown()
            sender.join()
            if self._sender_error is not None:
                raise self._sender_error

    def _write_outputs(self):
        """Genera los CSV desde el WAL. Si se cae a mitad, se regeneran enteros."""
        os.makedirs(OUTPUT_DIR, exist_ok=True)
        counts = {query_id: 0 for query_id in OUTPUTS}
        with ExitStack() as stack:
            files, writers = [], {}
            for query_id, (filename, header) in OUTPUTS.items():
                path = os.path.join(OUTPUT_DIR, filename)
                csvfile = stack.enter_context(
                    open(path, "w", newline="", encoding="utf-8")
                )
                files.append(csvfile)
                writer = csv.writer(csvfile, delimiter=",", quotechar='"')
                writer.writerow(header)
                writers[query_id] = writer
            for query_id, fields in self.state.results():
                writers[query_id].writerow(fields)
                counts[query_id] += 1
            for csvfile in files:
                csvfile.flush()
                os.fsync(csvfile.fileno())
        fsync_dir(OUTPUT_DIR)
        logging.info("Received all results. Per query: %s", counts)

    def run(self):
        """Se ejecuta (o retoma) hasta tener los CSV y que el gateway confirme que olvidó
        la ejecución. Reconecta las veces que haga falta."""
        while not self.closed:
            run = self.state.run
            try:
                if not run["done"]:
                    self._run_session()
                    self._close_socket()
                    self._write_outputs()
                    run["done"] = True
                    self.state.save()
                # Recién ahora, con todo en disco, el gateway puede borrar lo suyo.
                self._connect(done=True)
                self.state.clear()
                return
            except ConnectionLost as e:
                if self.closed:
                    return
                logging.warning("Conexión con el gateway perdida (%s), reintentando", e)
                time.sleep(RECONNECT_DELAY)
            except ext.RunAborted:
                logging.warning(
                    "El gateway abortó la ejecución %s, empieza otra", run["run_id"]
                )
                state_dir = os.path.dirname(self.state.run_path)
                self.state.clear()
                self.state = RunState(state_dir, run["input_file"])
            finally:
                self._close_socket()


def main() -> int:
    setup_logging()
    client = Client(RunState(STATE_DIR, INPUT_FILE))
    try:
        client.run()
    except Exception:
        logging.exception("Client failed")
        return 2
    finally:
        client.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())

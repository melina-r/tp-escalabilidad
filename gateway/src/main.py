import logging
import multiprocessing
import os
import shutil
import signal
import socket
import threading
import uuid
from functools import partial
from itertools import islice

from message_handler import MessageHandler

from common.middleware import MessageMiddlewareQueueRabbitMQ
from common.persistence import StateStore, atomic_write
from common.persistence.utils import fsync_dir
from common.protocol import external_protocol as ext
from common.protocol import partial_results
from common.protocol.partial_results import BatchResult, ClientAborted
from common.utils import heartbeat
from common.utils.logger import setup_logging

SERVER_HOST = os.environ.get("SERVER_HOST", "0.0.0.0")
SERVER_PORT = int(os.environ.get("SERVER_PORT", 8080))
MOM_HOST = os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]
OUTPUT_QUEUE = os.environ["OUTPUT_QUEUE"]
# EOFs que cierran un cliente: year_filter (CU1), mean_aggregation (CU5) y join
# (CU3 y CU4). Cada etapa manda uno solo por cliente.
QUERY_COUNT = int(os.environ.get("QUERY_COUNT", 3))
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", 100))
HANDSHAKE_TIMEOUT = float(os.environ.get("HANDSHAKE_TIMEOUT", 5))
WORKER_POOL_SIZE = int(os.environ.get("WORKER_POOL_SIZE", str(os.cpu_count() or 4)))
STATE_DIR = os.environ.get("STATE_DIR", "/state")
ABORT_GRACE = float(os.environ.get("ABORT_GRACE", 60))
SEND_LOCK = multiprocessing.Lock()
SESSIONS_LOCK = threading.RLock()
EOF_PREFIX = "eof/"
ABORTED_FILE = "aborted.bin"
ABORT_PENDING = b"pending"
ABORT_DONE = b"done"


class _NoState:
    """El ClientState no tiene estado más allá de los ids: StateStore pide uno igual."""

    def apply(self, payload):
        pass

    def to_bytes(self):
        return b""

    @staticmethod
    def from_bytes(data):
        return _NoState()


class ClientState:
    """Outbox de un cliente, en disco (STATE_DIR/<client_id>): los RESULT_BATCH ya
    codificados, en el orden en que se le mandan, y los EOFs (etapa, emisor).
    Que exista la carpeta significa "cliente conocido que no confirmó el final"."""

    def __init__(self, client_id):
        self.dir = os.path.join(STATE_DIR, client_id)
        os.makedirs(self.dir, exist_ok=True)
        fsync_dir(STATE_DIR)
        self.store = StateStore(self.dir)
        self.store.recover(_NoState())
        self.eofs = set()
        self.results = 0
        self.expected = {}
        self.received = {}
        for record_id, payload in self.store.iter_log():
            self._count(record_id, payload)
        self.dropped = False
        self.session = None
        self.cond = threading.Condition()

    def _count(self, record_id, payload):
        """Cuenta los registros del log para saber qué enviar al cliente y cuándo terminó."""
        if record_id.startswith(EOF_PREFIX):
            self.eofs.add(record_id)
            _, stage, emitter = record_id.split("/", 2)
            self.expected[(stage, int(emitter))] = int(payload)
        else:
            _, stage, emitter, bid = record_id.split("/", 3)
            self.received.setdefault((stage, int(emitter)), set()).add(bid)
            self.results += 1

    def _log(self, record_id, payload):
        """Agrega un registro al log y lo cuenta. Notifica a los hilos que esperan."""
        with self.cond:
            if self.dropped or self.store.is_processed(record_id):
                return
            self.store.log(record_id, payload)
            self._count(record_id, payload)
            self.cond.notify_all()

    def add_batch(self, stage, emitter_id, batch_id, payload):
        """Agrega un batch al log y lo cuenta. Notifica a los hilos que esperan."""
        self._log(f"b/{stage}/{emitter_id}/{batch_id}", payload)

    def add_eof(self, stage, emitter_id, emitted):
        """Agrega un EOF al log y lo cuenta. Notifica a los hilos que esperan."""
        self._log(f"{EOF_PREFIX}{stage}/{emitter_id}", str(emitted or 0).encode())

    def records(self):
        """Cantidad de registros (batches + EOFs) que ya están en el log."""
        return self.results + len(self.eofs)

    def complete(self):
        """Devuelve True si ya se recibieron todos los EOFs y todos los batches de cada emisor."""
        if len(self.eofs) < QUERY_COUNT:
            return False
        return all(
            len(self.received.get((stage, emitter), set())) >= expected
            for (stage, emitter), expected in self.expected.items()
        )

    def close(self):
        """Cierra el StateStore y marca el ClientState como descartado: no se puede reabrir."""
        with self.cond:
            self.dropped = True
            self.store.close()

    def drop(self):
        """Descarta el ClientState: cierra el StateStore y borra la carpeta del cliente."""
        with self.cond:
            self.close()
            shutil.rmtree(self.dir, ignore_errors=True)
            fsync_dir(STATE_DIR)


def _clients(seen, client_id):
    if client_id not in seen:
        seen[client_id] = ClientState(client_id)
    return seen[client_id]


def _aborted_path(client_id):
    return os.path.join(STATE_DIR, client_id, ABORTED_FILE)


def _start_timer(delay, function, *args):
    timer = threading.Timer(delay, function, args)
    timer.daemon = True
    timer.start()


def on_connection_lost(client_id, client, session, sessions, seen):
    """Se perdió `session`: si el cliente no abrió otra, tiene ABORT_GRACE para hacerlo."""
    with SESSIONS_LOCK:
        if client.session is not session:
            return
    logging.warning(
        f"[GATEWAY] Client {client_id} desconectado, abort en {ABORT_GRACE}s"
    )
    _start_timer(ABORT_GRACE, abort_if_gone, client_id, client, session, sessions, seen)


def abort_if_gone(client_id, client, session, sessions, seen):
    """Vencido el grace period, decide el abort. El marcador lo hace irrevocable:
    desde ahí open_session rechaza al cliente."""
    with SESSIONS_LOCK:
        if client.session is not session or seen.get(client_id) is not client:
            return
        atomic_write(_aborted_path(client_id), ABORT_PENDING)
        _close_session(sessions, seen, client_id)
    finish_abort(client_id, seen)


def finish_abort(client_id, seen):
    """Publica el abort y recién después borra el estado: una caída en el medio lo
    publica de nuevo al arrancar (los workers deben tolerar duplicados)."""
    try:
        queue = MessageMiddlewareQueueRabbitMQ(MOM_HOST, INPUT_QUEUE)
        try:
            queue.send(ClientAborted(client_id).to_tlv())
        finally:
            queue.close()
        client = seen.pop(client_id, None)
        if client is not None:
            client.close()
        path = _aborted_path(client_id)
        for name in os.listdir(os.path.dirname(path)):
            if name != ABORTED_FILE:
                os.remove(os.path.join(os.path.dirname(path), name))
        atomic_write(path, ABORT_DONE)
        logging.warning(f"[GATEWAY] Client {client_id} abortado")
    except Exception:
        logging.exception(f"[GATEWAY] Error abortando a {client_id}, se reintenta")
        _start_timer(ABORT_GRACE, finish_abort, client_id, seen)


def resume_aborts(sessions, seen):
    """Al arrancar: da el grace period a los recuperados y termina los aborts a medias."""
    for client_id, client in list(seen.items()):
        on_connection_lost(client_id, client, None, sessions, seen)
    for client_id in os.listdir(STATE_DIR):
        try:
            with open(_aborted_path(client_id), "rb") as file:
                pending = file.read() != ABORT_DONE
        except FileNotFoundError:
            continue
        if pending:
            _start_timer(0, finish_abort, client_id, seen)


def recover_clients():
    """Al arrancar: reabre el ClientState de cada cliente que quedó a medias."""
    os.makedirs(STATE_DIR, exist_ok=True)
    seen = {}
    for client_id in os.listdir(STATE_DIR):
        if os.path.exists(_aborted_path(client_id)):
            continue
        _clients(seen, client_id)
        logging.info(f"[GATEWAY] Recuperado cliente {client_id}")
    return seen


def _shutdown_socket(sock):
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass


def handshake(client_socket):
    """Lee HELLO y devuelve (client_id, received, done). El HELLO_ACK lo manda
    open_session, cuando el efecto del HELLO ya es durable.
    shortcut: bloquea el accept loop hasta HANDSHAKE_TIMEOUT por conexión."""
    client_socket.settimeout(HANDSHAKE_TIMEOUT)
    msg_type, body = ext.recv_msg(client_socket)
    if msg_type != ext.MsgType.HELLO:
        raise ValueError(f"Expected HELLO, got message type {msg_type}")
    client_id, received, done = body
    return str(uuid.UUID(client_id)), received, done


def handle_client_request(client_socket, client_id):
    """Corre en un proceso hijo. Devuelve True si el upload se cortó sin EOF: no
    puede saber si el cliente reconectó, así que el abort lo decide el padre."""
    stop = threading.Event()

    # El proceso hijo hereda el handler del padre: lo reemplazamos por uno propio.
    # Cerrar el socket desbloquea el recv() en el que suele estar esperando.
    def on_signal(signum, frame):
        logging.info(
            "[GATEWAY] Request handler recibió %s", signal.Signals(signum).name
        )
        stop.set()
        _shutdown_socket(client_socket)

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)
    handler = MessageHandler(client_id=client_id)
    input_queue = None
    try:
        input_queue = MessageMiddlewareQueueRabbitMQ(MOM_HOST, INPUT_QUEUE)
        while not stop.is_set():
            msg_type, body = ext.recv_msg(client_socket)

            if msg_type == ext.MsgType.ARTICLE_BATCH:
                # Un mensaje del cliente = un batch del pipeline; el id sale del seq
                # del cliente, así un reenvío tras una caída repite el mismo id.
                seq, rows = body
                articles = []
                for fields in rows:
                    try:
                        articles.append(handler.parse_article(fields))
                    except ValueError as e:
                        logging.error(
                            f"Error parsing article, registro descartado: {e}"
                        )
                # Aunque no quede ningún artículo válido: cada etapa cuenta un
                # batch por seq para saber que no le falta nada.
                input_queue.send(
                    BatchResult(client_id, articles, f"gateway/{seq}").to_tlv()
                )
                with SEND_LOCK:
                    ext.send_msg(client_socket, ext.MsgType.ACK)
                continue

            if msg_type == ext.MsgType.END_OF_UPLOAD:
                # body = cantidad total de batches (seq 0..total-1). Lo dice el
                # cliente porque tras una reconexión esta conexión puede no haber
                # visto ninguno.
                input_queue.send(handler.create_eof(body).to_tlv())
                with SEND_LOCK:
                    ext.send_msg(client_socket, ext.MsgType.ACK)
                return False

            raise ValueError(f"Unexpected client message type: {msg_type}")
    except (OSError, EOFError):
        _shutdown_socket(client_socket)
        if stop.is_set():
            logging.info("[GATEWAY] Request del cliente interrumpido por shutdown")
        else:
            logging.error("[GATEWAY] Conexión perdida durante request del cliente")
    except Exception:
        logging.exception("[GATEWAY] Error procesando request del cliente")
        # close() no alcanza: el padre tiene otro descriptor del mismo socket y
        # el cliente quedaría esperando el ACK. Con shutdown se entera y reconecta.
        _shutdown_socket(client_socket)
    finally:
        if input_queue is not None:
            input_queue.close()
        client_socket.close()
        logging.info("[GATEWAY] Finalizó handle_client_request")
    return not stop.is_set()


def _close_session(sessions, seen, client_id):
    """Corta la sesión anterior del cliente; su hilo emisor cierra el socket."""
    with SESSIONS_LOCK:
        session = sessions.pop(client_id, None)
    if session is None:
        return
    logging.warning(f"[GATEWAY] Cerrando sesión previa del client {client_id}")
    client = seen[client_id]
    with client.cond:
        session["closed"] = True
        client.cond.notify_all()
    _shutdown_socket(session["socket"])


def open_session(client_socket, sessions, seen):
    """HELLO -> HELLO_ACK. Devuelve el client_id, o None si el cliente sólo venía a
    confirmar que terminó (done=True): se borra su estado antes de responder, así
    el HELLO_ACK le asegura que ya no hace falta volver. También None si la corrida
    fue abortada: se le responde ABORTED para que empiece otra."""
    client_id, received, done = handshake(client_socket)
    session = {"socket": client_socket, "closed": False}
    with SESSIONS_LOCK:
        _close_session(sessions, seen, client_id)
        aborted = os.path.exists(_aborted_path(client_id))
        if done:
            # Con un abort decidido, el estado lo limpia finish_abort.
            client = None if aborted else seen.pop(client_id, None)
            if client is not None:
                client.drop()
        elif not aborted:
            client = _clients(seen, client_id)
            if received > client.results:
                raise ValueError(
                    f"Client {client_id} tiene {received} batches y el gateway {client.results}"
                )
            client.session = session  # invalida los aborts pendientes

    if aborted and not done:
        logging.warning(f"[GATEWAY] Client {client_id} volvió después del abort")
        ext.send_msg(client_socket, ext.MsgType.ABORTED)
        client_socket.close()
        return None

    try:
        ext.send_msg(client_socket, ext.MsgType.HELLO_ACK, client_id, BATCH_SIZE)
    except OSError:
        if not done:
            on_connection_lost(client_id, client, session, sessions, seen)
        raise
    if done:
        logging.info(f"[GATEWAY] Client {client_id} terminado")
        client_socket.close()
        return None

    client_socket.settimeout(None)
    with SESSIONS_LOCK:
        sessions[client_id] = session
    threading.Thread(
        target=send_results,
        args=(session, client, received, sessions, client_id),
        daemon=True,
    ).start()
    return client_id


def send_results(session, client, received, sessions, client_id):
    """Hilo emisor de una sesión: manda el outbox salteando los primeros `received`
    batches (los que el cliente ya tiene) y, cuando está completo, END_OF_RECORDS.
    Replay y resultados nuevos son el mismo camino."""
    sock = session["socket"]
    offset = consumed = 0
    try:
        while True:
            with client.cond:
                client.cond.wait_for(
                    lambda: (
                        session["closed"]
                        or client.records() > consumed
                        or client.complete()
                    )
                )
                if session["closed"]:
                    return
                records, end = client.records(), client.store.log_size()
                complete = client.complete()
            # islice: no leer más allá de lo durable, puede haber un append en curso.
            for record_id, payload in islice(
                client.store.iter_log(offset), records - consumed
            ):
                if record_id.startswith(EOF_PREFIX):
                    continue
                if received > 0:
                    received -= 1
                    continue
                with SEND_LOCK:
                    sock.sendall(payload)
            consumed, offset = records, end
            if complete:
                with SEND_LOCK:
                    ext.send_msg(sock, ext.MsgType.END_OF_RECORDS)
                return
    except OSError:
        logging.error("[GATEWAY] Conexión perdida enviando resultados")
    except Exception:
        logging.exception("[GATEWAY] Error enviando resultados")
        _shutdown_socket(sock)
    finally:
        with SESSIONS_LOCK:
            if sessions.get(client_id) is session:
                del sessions[client_id]
        sock.close()


def consume_result(message, ack, seen):
    """Un mensaje de results_queue -> un registro durable en el outbox -> ack.

    No depende de que el cliente esté conectado. Los duplicados se ackean y
    descartan; también los mensajes inválidos (con nack volverían para siempre) y
    los de clientes sin estado (ya confirmaron el final). Un error de disco no se
    atrapa: el proceso muere sin ackear."""
    try:
        result = partial_results.from_bytes(message)
        if isinstance(result, partial_results.EofResult):
            payload = None
        else:
            batch_id = getattr(result, "batch_id", None)
            if batch_id is None or batch_id.startswith(EOF_PREFIX):
                raise ValueError("resultado sin ID deduplicable")
            rows = MessageHandler(result.client).process_pipeline_messages(message)
            payload = bytes(
                ext.encode_msg(
                    ext.MsgType.RESULT_BATCH,
                    [(query_id, fields) for query_id, fields, _ in rows],
                )
            )
    except (ValueError, KeyError) as e:
        logging.error(f"[GATEWAY] Resultado inválido, se descarta: {e}")
        ack()
        return

    client = seen.get(result.client)
    if client is None:
        pass
    elif payload is None:
        # Los emitter_id se repiten entre etapas: se cuenta (etapa, emisor).
        client.add_eof(result.stage, result.emitter_id, result.emitted)
        logging.info(
            f"[GATEWAY] Received EOF from {result.stage}/{result.emitter_id}. "
            f"EOFs: {len(client.eofs)}/{QUERY_COUNT}"
        )
    else:
        client.add_batch(result.stage, result.emitter_id, batch_id, payload)
    ack()


def handle_client_response(output_queue, seen):
    """Multipexa por client_id, unico consumido de results_queue"""
    logging.info("[GATEWAY] Iniciando handle_client_response")

    try:
        output_queue.start_consuming(
            lambda message, ack, nack: consume_result(message, ack, seen)
        )
        # Si la señal llegó mientras se creaba la cola, no hay que empezar a consumir.
    except Exception:
        # Sin dispatcher el gateway no sirve, pero el heartbeat seguiría respondiendo:
        # morir para que el monitor lo reinicie.
        logging.exception(
            "[GATEWAY] Error en el loop de consumo, terminando el proceso"
        )
        os._exit(1)
    finally:
        logging.info("[GATEWAY] Finalizó handle_client_response")


def on_request_finished(lost_args, outcome):
    """outcome: el bool de handle_client_request, o la excepción con la que murió."""
    if outcome:
        on_connection_lost(*lost_args)
    else:
        threading.Thread(target=watch_session, args=(lost_args,), daemon=True).start()


def watch_session(lost_args):
    """Subido el EOF ya no hay proceso hijo leyendo: espera acá el cierre del socket.
    En una corrida normal también se cierra, pero el done=True llega antes que el abort."""
    sock = lost_args[2]["socket"]
    try:
        while sock.recv(1):
            pass
    except OSError:
        pass
    on_connection_lost(*lost_args)


def main():
    try:
        multiprocessing.set_start_method("fork")
    except RuntimeError:
        pass

    setup_logging()
    heartbeat.start()
    shutdown_event = threading.Event()
    sessions = {}
    seen = recover_clients()

    pool = multiprocessing.Pool(processes=WORKER_POOL_SIZE)
    output_queue = MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_QUEUE)
    dispatcher = threading.Thread(
        target=handle_client_response, args=(output_queue, seen)
    )
    dispatcher.start()

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_socket:
        server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_socket.bind((SERVER_HOST, SERVER_PORT))
        server_socket.listen(1)
        logging.info("[GATEWAY] Listening to connections")
        resume_aborts(sessions, seen)

        def signal_handler(signum, frame):
            shutdown_event.set()
            _shutdown_socket(server_socket)
            for session in list(sessions.values()):
                _shutdown_socket(session["socket"])

        signal.signal(signal.SIGTERM, signal_handler)
        signal.signal(signal.SIGINT, signal_handler)
        try:
            while not shutdown_event.is_set():
                try:
                    client_socket, _ = server_socket.accept()
                except OSError:
                    if not shutdown_event.is_set():
                        logging.exception("[GATEWAY] Error accepting client connection")
                    break

                logging.info("[GATEWAY] Accepted connection from client")
                try:
                    ext.enable_keepalive(client_socket)
                    client_id = open_session(client_socket, sessions, seen)
                except (OSError, EOFError, ValueError, KeyError):
                    logging.exception("[GATEWAY] Handshake fallido, cerrando conexión")
                    client_socket.close()
                    continue
                if client_id is None:
                    continue
                logging.info(f"[GATEWAY] Assigned client ID: {client_id}")
                client = seen[client_id]
                lost_args = (client_id, client, client.session, sessions, seen)
                # partial y no lambda: el loop reasigna las variables. Los callbacks
                # corren en un hilo del padre.
                pool.apply_async(
                    handle_client_request,
                    (client_socket, client_id),
                    callback=partial(on_request_finished, lost_args),
                    error_callback=partial(on_request_finished, lost_args),
                )

        except Exception as e:
            logging.exception(f"Error in gateway: {e}")
        finally:
            pool.terminate()
            pool.join()
            output_queue.stop_consuming()
            dispatcher.join()
            output_queue.close()
            for session in list(sessions.values()):
                session["socket"].close()
            heartbeat.stop()
        return 0


if __name__ == "__main__":
    main()

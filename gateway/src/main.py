import logging
import multiprocessing
import os
import signal
import socket
import threading
import uuid
from message_handler import MessageHandler

from common.middleware import MessageMiddlewareQueueRabbitMQ
from common.protocol import external_protocol as ext
from common.protocol.partial_results import BatchResult
from common.utils.logger import setup_logging
from common.utils import heartbeat
from common.protocol import partial_results

SERVER_HOST = os.environ.get("SERVER_HOST", "0.0.0.0")
SERVER_PORT = int(os.environ.get("SERVER_PORT", 8080))
MOM_HOST = os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]
OUTPUT_QUEUE = os.environ["OUTPUT_QUEUE"]
YEAR_FILTER_AMOUNT = int(os.environ.get("YEAR_FILTER_AMOUNT", 1))
QUERY_COUNT = int(os.environ.get("QUERY_COUNT", YEAR_FILTER_AMOUNT + 2))
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", 100))
HANDSHAKE_TIMEOUT = float(os.environ.get("HANDSHAKE_TIMEOUT", 5))
WORKER_POOL_SIZE = int(os.environ.get("WORKER_POOL_SIZE", str(os.cpu_count() or 4)))
SEND_LOCK = multiprocessing.Lock()


def _shutdown_socket(sock):
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass


def handshake(client_socket):
    """HELLO(client_id) -> HELLO_ACK(client_id, BATCH_SIZE). Devuelve el client_id.
    shortcut: bloquea el accept loop hasta HANDSHAKE_TIMEOUT por conexión."""
    client_socket.settimeout(HANDSHAKE_TIMEOUT)
    msg_type, client_id = ext.recv_msg(client_socket)
    if msg_type != ext.MsgType.HELLO:
        raise ValueError(f"Expected HELLO, got message type {msg_type}")
    client_id = str(uuid.UUID(client_id))
    ext.send_msg(client_socket, ext.MsgType.HELLO_ACK, client_id, BATCH_SIZE)
    client_socket.settimeout(None)
    return client_id


def handle_client_request(client_socket, client_id):
    stop = threading.Event()
    # El proceso hijo hereda el handler del padre: lo reemplazamos por uno propio.
    # Cerrar el socket desbloquea el recv() en el que suele estar esperando.
    def on_signal(signum, frame):
        logging.info("[GATEWAY] Request handler recibió %s", signal.Signals(signum).name)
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
                articles = [handler.parse_article(fields) for fields in rows]
                input_queue.send(BatchResult(client_id, articles, f"gateway/{seq}").to_tlv())
                with SEND_LOCK:
                    ext.send_msg(client_socket, ext.MsgType.ACK)
                continue

            if msg_type == ext.MsgType.END_OF_RECORDS:
                input_queue.send(handler.create_eof().to_tlv())
                with SEND_LOCK:
                    ext.send_msg(client_socket, ext.MsgType.ACK)
                return

            raise ValueError(f"Unexpected client message type: {msg_type}")
    except (OSError, EOFError):
        if stop.is_set():
            logging.info("[GATEWAY] Request del cliente interrumpido por shutdown")
        else:
            logging.error("[GATEWAY] Conexión perdida durante request del cliente")
    except Exception:
        logging.exception("[GATEWAY] Error procesando request del cliente")
    finally:
        if input_queue is not None:
            input_queue.close()
        client_socket.close()
        logging.info("[GATEWAY] Finalizó handle_client_request")

def _drop_session(sessions, seen, client_id):
    session = sessions.pop(client_id, None)
    seen.pop(client_id, None)
    if session is not None:
        try:
            session["socket"].close()
        except Exception:
            logging.exception("[GATEWAY] Error cerrando socket de sesión")


def consume_result(message, ack, nack, sessions, seen):
    """Un mensaje de results_queue -> un único RESULT_BATCH hacia el cliente.

    seen[client] = batches ya enviados y emisores de EOF ya contados. Una
    redelivery (batch o EOF repetido) se ackea y descarta: sin esto un EOF
    duplicado haría terminar al cliente antes de tiempo. El batch se registra
    después de enviarlo y antes de ackear."""
    client_id = None
    try:
        client_id = partial_results.PartialResult.extract_client_id(message)
        session = sessions.get(client_id)
        if session is None:
            ack()
            return

        result = partial_results.from_bytes(message)
        client_seen = seen.setdefault(client_id, {"batches": set(), "eofs": set()})

        if isinstance(result, partial_results.EofResult):
            # Los emitter_id se repiten entre etapas: se cuenta (etapa, emisor).
            client_seen["eofs"].add((result.stage, result.emitter_id))
            logging.info(
                f"[GATEWAY] Received EOF from {result.stage}/{result.emitter_id}. "
                f"EOFs: {len(client_seen['eofs'])}/{QUERY_COUNT}"
            )
            ack()
            if len(client_seen["eofs"]) >= QUERY_COUNT:
                with SEND_LOCK:
                    ext.send_msg(session["socket"], ext.MsgType.END_OF_RECORDS)
                _drop_session(sessions, seen, client_id)
            return

        batch_id = getattr(result, "batch_id", None)
        if batch_id is not None and batch_id in client_seen["batches"]:
            ack()
            return

        results = [
            (query_id, fields)
            for query_id, fields, _ in session["handler"].process_pipeline_messages(message)
        ]
        if results:
            with SEND_LOCK:
                ext.send_msg(session["socket"], ext.MsgType.RESULT_BATCH, results)
        if batch_id is not None:
            client_seen["batches"].add(batch_id)
        ack()
    except OSError:
        _drop_session(sessions, seen, client_id)
        logging.error("[GATEWAY] Conexión perdida enviando respuesta")
        ack()
    except Exception:
        logging.exception("[GATEWAY] Error procesando resultado de pipeline")
        nack()


def handle_client_response(output_queue, sessions):
    """ Multipexa por client_id, unico consumido de results_queue"""
    seen = {}
    logging.info("[GATEWAY] Iniciando handle_client_response")

    try:
        output_queue.start_consuming(
            lambda message, ack, nack: consume_result(message, ack, nack, sessions, seen)
        )
        # Si la señal llegó mientras se creaba la cola, no hay que empezar a consumir.
    except Exception:
        logging.exception("[GATEWAY] Error en el loop de consumo")
    finally:
        logging.info("[GATEWAY] Finalizó handle_client_response")

def main():
    try:
        multiprocessing.set_start_method("fork")
    except RuntimeError:
        pass

    setup_logging()
    heartbeat.start()
    shutdown_event = threading.Event()
    sessions = {}

    pool = multiprocessing.Pool(processes=WORKER_POOL_SIZE)
    output_queue = MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_QUEUE)
    dispatcher = threading.Thread(target=handle_client_response, args=(output_queue, sessions))
    dispatcher.start()

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_socket:
        server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_socket.bind((SERVER_HOST, SERVER_PORT))
        server_socket.listen(1)
        logging.info("[GATEWAY] Listening to connections")

        def signal_handler(signum, frame):
            shutdown_event.set()
            _shutdown_socket(server_socket)
            for session in sessions.values():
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
                    client_id = handshake(client_socket)
                except (OSError, EOFError, ValueError, KeyError):
                    logging.exception("[GATEWAY] Handshake fallido, cerrando conexión")
                    client_socket.close()
                    continue
                previous = sessions.get(client_id)
                if previous is not None:
                    logging.warning(f"[GATEWAY] Client {client_id} reconectó, cerrando sesión previa")
                    _shutdown_socket(previous["socket"])
                sessions[client_id] = {
                    "socket": client_socket,
                    "handler": MessageHandler(client_id),
                }
                logging.info(f"[GATEWAY] Assigned client ID: {client_id}")
                pool.apply_async(handle_client_request, (client_socket, client_id))

        except Exception as e:
            logging.exception(f"Error in gateway: {e}")
        finally:
            pool.terminate()
            pool.join()
            output_queue.stop_consuming()
            dispatcher.join()
            output_queue.close()
            for session in sessions.values():
                session["socket"].close()
            heartbeat.stop()
        return 0


if __name__ == "__main__":
    main()

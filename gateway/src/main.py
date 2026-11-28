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

SERVER_HOST = os.environ.get("SERVER_HOST", "0.0.0.0")
SERVER_PORT = int(os.environ.get("SERVER_PORT", 8080))
MOM_HOST = os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]
OUTPUT_QUEUE = os.environ["OUTPUT_QUEUE"]
YEAR_FILTER_AMOUNT = int(os.environ.get("YEAR_FILTER_AMOUNT", 1))
QUERY_COUNT = int(os.environ.get("QUERY_COUNT", YEAR_FILTER_AMOUNT + 2))
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", 100))


def _shutdown_socket(sock):
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass


def handle_client_request(sock_fd, client_id, shutdown_event, send_lock):
    # Reconstruir el socket individual en este proceso a partir del descriptor
    client_socket = socket.fromfd(sock_fd, socket.AF_INET, socket.SOCK_STREAM)
    seq = 0
    # El proceso hijo hereda el handler del padre: lo reemplazamos por uno propio.
    # Cerrar el socket desbloquea el recv() en el que suele estar esperando.
    def on_signal(signum, frame):
        logging.info("[GATEWAY] Request handler recibió %s", signal.Signals(signum).name)
        shutdown_event.set()
        _shutdown_socket(client_socket)

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)
    handler = MessageHandler(client_id=client_id)
    input_queue = None
    try:
        batch = []
        input_queue = MessageMiddlewareQueueRabbitMQ(MOM_HOST, INPUT_QUEUE)
        while not shutdown_event.is_set():
            msg_type, body = ext.recv_msg(client_socket)

            if msg_type == ext.MsgType.ARTICLE:
                batch.append(handler.parse_article(body))
                if len(batch) >= BATCH_SIZE:
                    input_queue.send(BatchResult(client_id, batch, f"gateway/{seq}").to_tlv())
                    seq += 1
                    batch.clear()
                with send_lock:
                    ext.send_msg(client_socket, ext.MsgType.ACK)
                continue

            if msg_type == ext.MsgType.END_OF_RECORDS:
                if batch:
                    input_queue.send(BatchResult(client_id, batch, f"gateway/{seq}").to_tlv())
                    seq += 1
                input_queue.send(handler.create_eof().to_tlv())
                with send_lock:
                    ext.send_msg(client_socket, ext.MsgType.ACK)
                return

            if msg_type == ext.MsgType.ARTICLE_BATCH:
                for fields in body:                      # body = list[list[str]]
                    batch.append(handler.parse_article(fields))
                    if len(batch) >= BATCH_SIZE:
                        input_queue.send(BatchResult(client_id, batch, f"gateway/{seq}").to_tlv())
                        seq += 1   
                        batch.clear()
                with send_lock:
                    ext.send_msg(client_socket, ext.MsgType.ACK)
                continue

            raise ValueError(f"Unexpected client message type: {msg_type}")
    except (OSError, EOFError):
        if shutdown_event.is_set():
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


def handle_client_response(sock_fd, client_id, shutdown_event, send_lock):
    # Reconstruir el socket individual en este proceso a partir del descriptor
    client_socket = socket.fromfd(sock_fd, socket.AF_INET, socket.SOCK_STREAM)
    handler = MessageHandler(client_id=client_id)
    output_queue = None
    eof_count = 0
    logging.info("[GATEWAY] Iniciando handle_client_response")

    # Reemplaza el handler heredado del padre: corta el consumo de resultados.
    def on_signal(signum, frame):
        logging.info("[GATEWAY] Response handler recibió %s", signal.Signals(signum).name)
        shutdown_event.set()
        if output_queue is not None:
            output_queue.add_callback_threadsafe(output_queue.stop_consuming)

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)

    def consume_result(message, ack, nack):
        nonlocal eof_count
        try:
            if not handler.matches_client_id(message):
                ack()
                return

            # Un mensaje de la MOM (posiblemente un BatchResult) -> un único
            # RESULT_BATCH hacia el cliente, en vez de un RESULT por fila.
            results = []
            finished = False
            for query_id, fields, is_eof in handler.process_pipeline_messages(message):
                if is_eof:
                    eof_count += 1
                    logging.info(
                        f"[GATEWAY] Received EOF for query {query_id}. EOF count: {eof_count}"
                    )
                    if eof_count == QUERY_COUNT:
                        finished = True
                        break
                else:
                    results.append((query_id, fields))

            if results:
                with send_lock:
                    ext.send_msg(client_socket, ext.MsgType.RESULT_BATCH, results)
            ack()
            if finished:
                with send_lock:
                    ext.send_msg(client_socket, ext.MsgType.END_OF_RECORDS)
                output_queue.stop_consuming()
        except OSError:
            if not shutdown_event.is_set():
                logging.error("[GATEWAY] Conexión perdida enviando respuesta")
            ack()
            output_queue.stop_consuming()
        except Exception:
            logging.exception("[GATEWAY] Error procesando resultado de pipeline")
            nack()

    try:
        output_queue = MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_QUEUE)
        # Si la señal llegó mientras se creaba la cola, no hay que empezar a consumir.
        if not shutdown_event.is_set():
            output_queue.start_consuming(consume_result)
    except Exception:
        logging.exception("[GATEWAY] Error en el loop de consumo")
    finally:
        shutdown_event.set()
        if output_queue is not None:
            output_queue.close()
        client_socket.close()
        logging.info("[GATEWAY] Finalizó handle_client_response")


class ClientSession:
    """Recursos del cliente que se está atendiendo, accesibles desde el handler de señales."""

    def __init__(self, client_socket, shutdown_event):
        self.client_socket = client_socket
        self.shutdown_event = shutdown_event
        self.processes = []

    def stop(self):
        self.shutdown_event.set()
        # El fd está compartido con los hijos (fork): el shutdown desbloquea su recv().
        _shutdown_socket(self.client_socket)
        for process in self.processes:
            if process.is_alive():
                process.terminate()  # SIGTERM: cada hijo hace su propio cierre ordenado


def handle_signal(signum, server_socket, server_shutdown_event, session):
    logging.info("Received %s signal. Shutting down gateway.", signal.Signals(signum).name)
    server_shutdown_event.set()
    _shutdown_socket(server_socket)
    if session is not None:
        session.stop()


def main():
    try:
        multiprocessing.set_start_method("fork")
    except RuntimeError:
        pass

    setup_logging()
    manager = multiprocessing.Manager()
    heartbeat.start()
    server_shutdown_event = manager.Event()

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_socket:
        server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_socket.bind((SERVER_HOST, SERVER_PORT))
        server_socket.listen(1)
        logging.info("[GATEWAY] Listening to connections")

        session = None

        def signal_handler(signum, frame):
            handle_signal(signum, server_socket, server_shutdown_event, session)

        signal.signal(signal.SIGTERM, signal_handler)
        signal.signal(signal.SIGINT, signal_handler)

        try:
            while not server_shutdown_event.is_set():
                try:
                    client_socket, _ = server_socket.accept()
                except OSError:
                    if not server_shutdown_event.is_set():
                        logging.exception("[GATEWAY] Error accepting client connection")
                    break

                logging.info("[GATEWAY] Accepted connection from client")
                client_shutdown_event = manager.Event()
                session = ClientSession(client_socket, client_shutdown_event)
                # Lock del SO heredado por fork: sin round-trip IPC al Manager
                # en cada acquire/release (se toma una vez por mensaje enviado).
                send_lock = multiprocessing.Lock()
                client_id = str(uuid.uuid4())
                logging.info(f"[GATEWAY] Assigned client ID: {client_id}")

                # Obtener el File Descriptor numérico del socket
                sock_fd = client_socket.fileno()

                try:
                    p_req = multiprocessing.Process(
                        target=handle_client_request,
                        args=(sock_fd, client_id, client_shutdown_event, send_lock),
                    )
                    p_res = multiprocessing.Process(
                        target=handle_client_response,
                        args=(sock_fd, client_id, client_shutdown_event, send_lock),
                    )

                    session.processes = [p_req, p_res]
                    p_req.start()
                    p_res.start()
                    # Una señal pudo llegar entre el accept y el start: no esperar en vano.
                    if server_shutdown_event.is_set():
                        session.stop()

                    p_req.join()
                    p_res.join()

                except Exception:
                    logging.exception("[GATEWAY] Error handling client connection")
                    if p_req.is_alive():
                        p_req.terminate()
                    if p_res.is_alive():
                        p_res.terminate()
                finally:
                    _shutdown_socket(client_socket)
                    client_socket.close()
                    session = None

        except Exception as e:
            logging.exception(f"Error in gateway: {e}")
        finally:
            heartbeat.stop()
            manager.shutdown()
        return 0


if __name__ == "__main__":
    main()

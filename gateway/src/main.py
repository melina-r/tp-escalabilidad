import logging
import multiprocessing
import os
import signal
import socket
import uuid

from message_handler import MessageHandler

from common.middleware import MessageMiddlewareQueueRabbitMQ
from common.protocol import external_protocol as ext
from common.protocol.partial_results import BatchResult
from common.utils.logger import setup_logging

SERVER_HOST = os.environ.get("SERVER_HOST", "0.0.0.0")
SERVER_PORT = int(os.environ.get("SERVER_PORT", 8080))
MOM_HOST = os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]
OUTPUT_QUEUE = os.environ["OUTPUT_QUEUE"]
YEAR_FILTER_AMOUNT = int(os.environ.get("YEAR_FILTER_AMOUNT", 1))
QUERY_COUNT = int(os.environ.get("QUERY_COUNT", YEAR_FILTER_AMOUNT + 2))
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", 20))

setup_logging()


def handle_client_request(sock_fd, client_id, shutdown_event, send_lock):
    # Reconstruir el socket individual en este proceso a partir del descriptor
    client_socket = socket.fromfd(sock_fd, socket.AF_INET, socket.SOCK_STREAM)
    handler = MessageHandler(client_id=client_id)
    input_queue = None
    message_count = 0
    try:
        batch = []
        input_queue = MessageMiddlewareQueueRabbitMQ(MOM_HOST, INPUT_QUEUE)
        while not shutdown_event.is_set():
            msg_type, body = ext.recv_msg(client_socket)
            message_count += 1
            if msg_type == ext.MsgType.ARTICLE:
                batch.append(handler.parse_article(body))
                if len(batch) >= BATCH_SIZE:
                    input_queue.send(BatchResult(client_id, batch).to_tlv())
                    batch.clear()
                with send_lock:
                    ext.send_msg(client_socket, ext.MsgType.ACK)
                continue

            if msg_type == ext.MsgType.END_OF_RECORDS:
                logging.info(f"[GATEWAY] Received END_OF_RECORDS from client {client_id}")
                if batch:
                    input_queue.send(BatchResult(client_id, batch).to_tlv())
                input_queue.send(handler.create_eof().to_tlv())
                with send_lock:
                    ext.send_msg(client_socket, ext.MsgType.ACK)
                return

            if msg_type == ext.MsgType.ARTICLE_BATCH:
                logging.info(f"[GATEWAY] Received ARTICLE_BATCH with {len(body)} articles - msg_count: {message_count}")
                for fields in body:                      # body = list[list[str]]
                    batch.append(handler.parse_article(fields))
                    if len(batch) >= BATCH_SIZE:
                        input_queue.send(BatchResult(client_id, batch).to_tlv())
                        batch.clear()
                with send_lock:
                    ext.send_msg(client_socket, ext.MsgType.ACK)
                continue

            raise ValueError(f"Unexpected client message type: {msg_type}")
    except OSError:
        if not shutdown_event.is_set():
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

    def consume_result(message, ack, nack):
        nonlocal eof_count
        batch = []
        try:
            if not handler.matches_client_id(message):
                ack()
                return

            for query_id, fields, is_eof in handler.process_pipeline_messages(message):
                if is_eof:
                    eof_count += 1
                    logging.info(
                        f"[GATEWAY] Received EOF for query {query_id}. EOF count: {eof_count}"
                    )
                    if eof_count == QUERY_COUNT:
                        ack()
                        with send_lock:
                            ext.send_msg(client_socket, ext.MsgType.END_OF_RECORDS)
                        output_queue.stop_consuming()
                        return
                else:
                    batch.append((query_id, fields))
                    if len(batch) >= BATCH_SIZE:
                        with send_lock:
                            ext.send_msg(client_socket, ext.MsgType.RESULT_BATCH, batch)
                        batch.clear()
            ack()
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
        output_queue.start_consuming(consume_result)
    except Exception:
        logging.exception("[GATEWAY] Error en el loop de consumo")
    finally:
        shutdown_event.set()
        if output_queue is not None:
            output_queue.close()
        client_socket.close()
        logging.info("[GATEWAY] Finalizó handle_client_response")


def handle_signal(signum, frame, server_socket, server_shutdown_event, client_shutdown_event):
    logging.info("Received %s signal. Shutting down gateway.", signal.Signals(signum).name)
    server_shutdown_event.set()
    if client_shutdown_event is not None:
        client_shutdown_event.set()
    try:
        server_socket.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass


def main():
    try:
        multiprocessing.set_start_method("fork")
    except RuntimeError:
        pass

    logging.basicConfig(level=logging.INFO)
    manager = multiprocessing.Manager()
    server_shutdown_event = manager.Event()

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_socket:
        server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_socket.bind((SERVER_HOST, SERVER_PORT))
        server_socket.listen(1)
        logging.info("[GATEWAY] Listening to connections")

        client_shutdown_event = None

        def signal_handler(signum, frame):
            handle_signal(signum, frame, server_socket, server_shutdown_event, client_shutdown_event)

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
                send_lock = manager.Lock()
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

                    p_req.start()
                    p_res.start()

                    p_req.join()
                    p_res.join()

                except Exception:
                    logging.exception("[GATEWAY] Error handling client connection")
                    if p_req.is_alive():
                        p_req.terminate()
                    if p_res.is_alive():
                        p_res.terminate()
                finally:
                    try:
                        client_socket.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    client_socket.close()
                    client_shutdown_event = None

        except Exception as e:
            logging.exception(f"Error in gateway: {e}")
        finally:
            manager.shutdown()
    return 0


if __name__ == "__main__":
    main()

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

SERVER_HOST = os.environ.get("SERVER_HOST", "0.0.0.0")
SERVER_PORT = int(os.environ.get("SERVER_PORT", 8080))
MOM_HOST = os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]
OUTPUT_QUEUE = os.environ["OUTPUT_QUEUE"]
QUERY_COUNT = int(os.environ.get("QUERY_COUNT", 4))


def handle_client_request(client_socket, handler, shutdown_event, send_lock):
    input_queue = None
    try:
        input_queue = MessageMiddlewareQueueRabbitMQ(MOM_HOST, INPUT_QUEUE)
        while True:
            msg_type, body = ext.recv_msg(client_socket)

            if msg_type == ext.MsgType.ARTICLE:
                input_queue.send(handler.parse_article(body).to_tlv())
                with send_lock:
                    ext.send_msg(client_socket, ext.MsgType.ACK)
                continue

            if msg_type == ext.MsgType.END_OF_RECORDS:
                input_queue.send(handler.create_eof().to_tlv())
                with send_lock:
                    ext.send_msg(client_socket, ext.MsgType.ACK)
                return

            raise ValueError(f"Unexpected client message type: {msg_type}")
    except OSError:
        if not shutdown_event.is_set():
            logging.error("The connection with the client was lost")
    except Exception:
        logging.exception("Error processing client data")
    finally:
        if input_queue is not None:
            input_queue.close()
        print("[GATEWAY] Finished handling client request")


def handle_client_response(client_socket, handler, shutdown_event, send_lock):
    output_queue = None
    shutdown_thread = None
    eof_count = 0

    def consume_result(message, ack, nack):
        nonlocal eof_count
        try:
            if not handler.matches_client_id(message):
                ack()
                return
            query_id, fields, is_eof = handler.process_pipeline_message(message)
            if is_eof:
                eof_count += 1
                logging.info(f"Received EOF for query {query_id}. EOF count: {eof_count}/{QUERY_COUNT}")
                if eof_count == QUERY_COUNT:
                    ack()
                    with send_lock:
                        ext.send_msg(client_socket, ext.MsgType.END_OF_RECORDS)
                    output_queue.stop_consuming()
                    return
            else:
                with send_lock:
                    ext.send_msg(client_socket, ext.MsgType.RESULT, query_id, fields)
            ack()
        except OSError:
            if not shutdown_event.is_set():
                logging.error("The connection with the client was lost")
            ack()
            output_queue.stop_consuming()
        except Exception:
            logging.exception("Error processing pipeline result")
            nack()

    try:
        output_queue = MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_QUEUE)
        shutdown_thread = threading.Thread(
            target=stop_consuming_on_shutdown,
            args=(output_queue, shutdown_event),
            daemon=True,
        )
        shutdown_thread.start()
        output_queue.start_consuming(consume_result)
    finally:
        try:
            shutdown_event.set()
            if shutdown_thread is not None:
                shutdown_thread.join()
        finally:
            if output_queue is not None:
                output_queue.close()
            try:
                client_socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            client_socket.close()


def stop_consuming_on_shutdown(output_queue, shutdown_event):
    shutdown_event.wait()
    output_queue.stop_consuming()


def handle_signal(
    signum,
    frame,
    server_socket,
    client_socket,
    server_shutdown_event,
    client_shutdown_event,
):
    logging.info(
        "Received %s signal. Shutting down gateway.", signal.Signals(signum).name
    )
    server_shutdown_event.set()
    if client_shutdown_event is not None:
        client_shutdown_event.set()
    try:
        server_socket.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass
    if client_socket is not None:
        try:
            client_socket.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


def main():  # TODO: check si está bien no usar pool
    logging.basicConfig(level=logging.INFO)
    manager = multiprocessing.Manager()
    server_shutdown_event = manager.Event()

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_socket:
        server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_socket.bind((SERVER_HOST, SERVER_PORT))
        server_socket.listen(1)
        logging.info("[GATEWAY] Listening to connections")
        client_socket = None
        client_shutdown_event = None

        def signal_handler(signum, frame):
            handle_signal(
                signum,
                frame,
                server_socket,
                client_socket,
                server_shutdown_event,
                client_shutdown_event,
            )

        signal.signal(signal.SIGTERM, signal_handler)
        signal.signal(signal.SIGINT, signal_handler)

        try:
            while not server_shutdown_event.is_set():
                try:
                    client_socket, _ = server_socket.accept()
                except OSError:
                    if not server_shutdown_event.is_set():
                        logging.exception("Error accepting client connection")
                    break

                print("[GATEWAY] Accepted connection from client")
                client_shutdown_event = manager.Event()
                pool = multiprocessing.Pool(processes=2)
                pool_terminated = False
                try:
                    handler = MessageHandler(client_id=str(uuid.uuid4()))
                    send_lock = manager.Lock()
                    request_task = pool.apply_async(
                        handle_client_request,
                        (client_socket, handler, client_shutdown_event, send_lock),
                    )
                    response_task = pool.apply_async(
                        handle_client_response,
                        (client_socket, handler, client_shutdown_event, send_lock),
                    )
                    request_task.get()
                    response_task.get()
                except Exception:
                    logging.exception("Error handling client connection")
                    pool.terminate()
                    pool_terminated = True
                finally:
                    if not pool_terminated:
                        pool.close()
                    pool.join()
                    try:
                        client_socket.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    client_socket.close()
                    client_socket = None
                    client_shutdown_event = None
        except Exception as e:
            logging.exception(f"Error in gateway: {e}")
        finally:
            manager.shutdown()
    return 0


if __name__ == "__main__":
    main()

import logging
import multiprocessing
import os
import signal
import socket

from message_handler import MessageHandler

from common.middleware import MessageMiddlewareQueueRabbitMQ
from common.protocol import external_protocol as ext

SERVER_HOST = os.environ.get("SERVER_HOST", "0.0.0.0")
SERVER_PORT = int(os.environ.get("SERVER_PORT", 8080))
MOM_HOST = os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]
OUTPUT_QUEUE = os.environ["OUTPUT_QUEUE"]
QUERY_COUNT = 4


def handle_client_request(client_socket, handler):
    input_queue = MessageMiddlewareQueueRabbitMQ(MOM_HOST, INPUT_QUEUE)
    try:
        while True:
            msg_type, body = ext.recv_msg(client_socket)

            if msg_type == ext.MsgType.ARTICLE:
                input_queue.send(handler.parse_article(body).to_tlv())
                ext.send_msg(client_socket, ext.MsgType.ACK)
                continue

            if msg_type == ext.MsgType.END_OF_RECORDS:
                input_queue.send(handler.create_eof().to_tlv())
                ext.send_msg(client_socket, ext.MsgType.ACK)
                return

            raise ValueError(f"Unexpected client message type: {msg_type}")
    except socket.error:
        logging.error("The connection with the client was lost")
    except Exception:
        logging.exception("Error processing client data")
    finally:
        input_queue.close()


def handle_client_response(client_socket, handler):
    output_queue = MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_QUEUE)
    eof_count = 0

    def consume_result(message, ack, nack):
        nonlocal eof_count
        try:
            query_id, fields, is_eof = handler.process_pipeline_message(message)
            if is_eof:
                eof_count += 1
                if eof_count == QUERY_COUNT:
                    ack()
                    ext.send_msg(client_socket, ext.MsgType.END_OF_RECORDS)
                    output_queue.stop_consuming()
                    return
            else:
                ext.send_msg(client_socket, ext.MsgType.RESULT, query_id, fields)
            ack()
        except socket.error:
            logging.error("The connection with the client was lost")
            ack()
            output_queue.stop_consuming()
        except Exception:
            logging.exception("Error processing pipeline result")
            nack()

    try:
        output_queue.start_consuming(consume_result)
    finally:
        output_queue.close()
        try:
            client_socket.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        client_socket.close()


def handle_sigterm(server_socket, client_socket):
    try:
        server_socket.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass
    try:
        client_socket.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass


def main():
    logging.basicConfig(level=logging.INFO)

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_socket:
        server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_socket.bind((SERVER_HOST, SERVER_PORT))
        server_socket.listen(1)
        logging.info("[GATEWAY] Listening to connections")
        client_socket, _ = server_socket.accept()
        handler = MessageHandler()

        with multiprocessing.Pool(processes=2) as pool:
            response_task = pool.apply_async(
                handle_client_response, (client_socket, handler)
            )
            request_task = pool.apply_async(
                handle_client_request, (client_socket, handler)
            )
            signal.signal(
                signal.SIGTERM,
                lambda signum, frame: handle_sigterm(
                    server_socket, client_socket
                ),
            )
            request_task.get()
            response_task.get()

        client_socket.close()
    return 0


if __name__ == "__main__":
    main()

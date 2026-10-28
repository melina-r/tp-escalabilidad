import logging
import multiprocessing
import os
import signal
import socket

from common.middleware import MessageMiddlewareQueueRabbitMQ
from common.protocol import external_protocol as ext
from message_handler import MessageHandler

SERVER_HOST = os.environ.get("SERVER_HOST", "0.0.0.0")
SERVER_PORT = int(os.environ.get("SERVER_PORT", 8080))
MOM_HOST = os.environ["MOM_HOST"]
INPUT_QUEUE = os.environ["INPUT_QUEUE"]   # artículos hacia el pipeline
OUTPUT_QUEUE = os.environ["OUTPUT_QUEUE"]  # resultados desde el pipeline


def handle_client_request(client_socket, handler):
    output_queue = MessageMiddlewareQueueRabbitMQ(MOM_HOST, INPUT_QUEUE)
    try:
        while True:
            msg_type, body = ext.recv_msg(client_socket)

            if msg_type == ext.MsgType.ARTICLE:
                output_queue.send(handler.serialize_data_message(body))
                ext.send_msg(client_socket, ext.MsgType.ACK)

            if msg_type == ext.MsgType.END_OF_RECORDS:
                output_queue.send(handler.serialize_eof_message(body))
                ext.send_msg(client_socket, ext.MsgType.ACK)
                return
    except socket.error:
        logging.error("The connection with the client was lost")
    except Exception as e:
        logging.error(e)
    finally:
        output_queue.close()


def handle_client_response(client_list):
    input_queue = MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_QUEUE)

    def _consume_result(message, ack, nack):
        client_index = 0
        try:
            for [handler, client_socket] in client_list:
                fields = handler.deserialize_result_message(message)
                if fields is None:
                    client_index += 1
                    continue
                # TODO: mapear `fields` -> (query_id, rows) según el formato
                # interno de resultados que defina el pipeline.
                ack()
                return
            ack()
        except socket.error:
            logging.error("The connection with the client was lost")
            client_list.pop(client_index)
            ack()
        except Exception as e:
            logging.error(e)
            nack()

    input_queue.start_consuming(_consume_result)
    input_queue.close()


def handle_sigterm(server_socket, client_list, sigterm_received):
    server_socket.shutdown(socket.SHUT_RDWR)
    for [_, client_socket] in client_list:
        client_socket.shutdown(socket.SHUT_RDWR)
    sigterm_received.value = 1


def main():
    logging.basicConfig(level=logging.INFO)

    with multiprocessing.Manager() as manager:
        client_list = manager.list()
        sigterm_received = manager.Value("c_short", 0)
        with multiprocessing.Pool(processes=os.process_cpu_count()) as pool:
            pool.apply_async(handle_client_response, (client_list,))

            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_socket:
                logging.info("[GATEWAY] Listening to connections")
                server_socket.bind((SERVER_HOST, SERVER_PORT))
                server_socket.listen()
                signal.signal(
                    signal.SIGTERM,
                    lambda s, f: handle_sigterm(
                        server_socket, client_list, sigterm_received
                    ),
                )
                while True:
                    try:
                        client_socket, _ = server_socket.accept()
                        logging.info("[GATEWAY] A new client has connected")
                        handler = MessageHandler()
                        client_list.append([handler, client_socket])
                        pool.apply_async(
                            handle_client_request, (client_socket, handler)
                        )
                    except socket.error:
                        return 0 if sigterm_received.value else 1
                    except Exception as e:
                        logging.error(e)
                        return 2
    return 0


if __name__ == "__main__":
    main()
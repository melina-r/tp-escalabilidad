import logging
import os
import socket
import threading

HEARTBEAT_PORT = int(os.getenv("HEARTBEAT_PORT", "9500"))
PONG = b"PONG"


def _create_socket():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("0.0.0.0", HEARTBEAT_PORT))
    return sock


_running = False


def _responder_loop(sock):

    while _running:
        try:
            data, address = sock.recvfrom(1024)
            sock.sendto(PONG, address)
        except socket.timeout:
            continue
        except OSError:
            break


_socket = None
_thread = None


def start():
    global _socket, _thread, _running
    _socket = _create_socket()
    _socket.settimeout(0.5)
    _running = True
    _thread = threading.Thread(target=_responder_loop, args=(_socket,), daemon=True)
    _thread.start()
    logging.info(f"Heartbeat responder listening on UDP port {HEARTBEAT_PORT}")


def stop():
    global _socket, _thread, _running
    _running = False
    if _thread:
        _thread.join()
        _thread = None
    if _socket:
        _socket.close()
        _socket = None

    logging.info("Heartbeat responder stopped")

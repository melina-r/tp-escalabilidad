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
    """Bloquea en recvfrom sin timeout: no se despierta si no llega nada.
    stop() lo destraba mandándole un datagrama."""
    while _running:
        try:
            data, address = sock.recvfrom(1024)
            if _running:
                sock.sendto(PONG, address)
        except OSError:
            break


def _wake_responder():
    """Destraba el recvfrom del hilo con un datagrama propio."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as waker:
        sent = waker.sendto(b"STOP", ("127.0.0.1", HEARTBEAT_PORT))
        if sent != len(b"STOP"):
            logging.warning("Heartbeat: no se pudo despertar al responder")


_socket = None
_thread = None


def start():
    global _socket, _thread, _running
    _socket = _create_socket()
    _running = True
    _thread = threading.Thread(target=_responder_loop, args=(_socket,), daemon=True)
    _thread.start()
    logging.info(f"Heartbeat responder listening on UDP port {HEARTBEAT_PORT}")


def stop():
    global _socket, _thread, _running
    _running = False
    if _thread:
        try:
            _wake_responder()
        except OSError:
            logging.exception("Heartbeat: error al despertar al responder")
        _thread.join(timeout=1.0)
        _thread = None
    if _socket:
        _socket.close()
        _socket = None

    logging.info("Heartbeat responder stopped")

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

def _responder_loop(sock):
    while True:
        try:
            data, address = sock.recvfrom(1024)
            sock.sendto(PONG, address)
        except OSError:
            break

_socket = None
_thread = None

def start():
    global _socket, _thread
    _socket = _create_socket()
    _thread = threading.Thread(target=_responder_loop, args=(_socket,), daemon=True)
    _thread.start()
    logging.info(f"Heartbeat responder listening on UDP port {HEARTBEAT_PORT}")

def stop():
    global _socket, _thread
    if _socket:
        _socket.close()
        _socket = None
    if _thread:
        _thread.join()
        _thread = None
    logging.info("Heartbeat responder stopped")
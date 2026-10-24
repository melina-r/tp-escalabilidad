import logging
import signal
import socket
import sys
import time

server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server_socket.bind(('0.0.0.0', 8080))
server_socket.listen()

logging.basicConfig(level=logging.INFO)
logging.info("[GATEWAY] Escuchando en el puerto 8080...")

running = True

def handle_sigterm(signum, frame):
    """Captura SIGTERM/SIGINT para un Graceful Quit."""
    global running

    logging.info("[GATEWAY] Señal {signum} recibida. Deteniendo servicios...")
    running = False

def main():
    global running
    logging.basicConfig(level=logging.INFO)
    logging.info("[GATEWAY] Iniciado correctamente. Esperando conexiones/mensajes...")

    signal.signal(signal.SIGTERM, handle_sigterm)
    signal.signal(signal.SIGINT, handle_sigterm)

    while running:
        time.sleep(1)

    logging.info("[GATEWAY] Proceso finalizado.")
    sys.exit(0)
    return 0


if __name__ == "__main__":
    main()

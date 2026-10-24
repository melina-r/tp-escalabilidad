import logging
import signal
import sys
import time

running = True

def handle_sigterm(signum, frame):
    """Captura SIGTERM/SIGINT para un Graceful Quit."""
    global running

    logging.info("[ARTICLE_WC] Señal {signum} recibida. Deteniendo servicios...")
    running = False

def main():
    global running
    logging.basicConfig(level=logging.INFO)
    logging.info("[ARTICLE_WC] Iniciado correctamente. Esperando conexiones/mensajes...")

    signal.signal(signal.SIGTERM, handle_sigterm)
    signal.signal(signal.SIGINT, handle_sigterm)

    while running:
        time.sleep(1)

    logging.info("[ARTICLE_WC] Proceso finalizado.")
    sys.exit(0)
    return 0


if __name__ == "__main__":
    main()

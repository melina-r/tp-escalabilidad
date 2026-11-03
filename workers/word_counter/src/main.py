import logging
import signal
import sys
import time

running = True

def handle_sigterm(signum, frame):
    """Captura SIGTERM/SIGINT para un Graceful Quit."""
    global running

    logging.info("[WORD_COUNTER] Señal {signum} recibida. Deteniendo servicios...")
    running = False

class WordCounter:
    def __init__(self, input_queue=None, output_queue=None):
        self.input_queue = input_queue
        self.output_queue = output_queue
        self.shutdown = False

    pass

def main():
    global running
    logging.basicConfig(level=logging.INFO)
    logging.info("[WORD_COUNTER] Iniciado correctamente. Esperando conexiones/mensajes...")

    signal.signal(signal.SIGTERM, handle_sigterm)
    signal.signal(signal.SIGINT, handle_sigterm)

    while running:
        time.sleep(1)

    logging.info("[WORD_COUNTER] Proceso finalizado.")
    sys.exit(0)
    return 0


if __name__ == "__main__":
    main()

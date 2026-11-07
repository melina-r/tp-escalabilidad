import logging
import os
import signal
import sys

from common.middleware.middleware_rabbitmq import MessageMiddlewareQueueRabbitMQ
from common.protocol.partial_results import (
    BatchResult,
    EofResult,
    SharedWord,
    Top20,
    WordCount,
    from_bytes,
)
from common.utils.logger import setup_logging

setup_logging()

running = True

MOM_HOST = os.environ.get("MOM_HOST", "localhost")
INPUT_QUEUE = os.environ.get("INPUT_QUEUE", "join_input")  # word_counter_output
OUTPUT_QUEUE = os.environ.get("OUTPUT_QUEUE", "join_output")  # gateway input
UPSTREAM_AMOUNT = int(os.environ.get("UPSTREAM_AMOUNT", "1"))

class Join:
    def __init__(self, input_queue=None, output_queue=None):
        if input_queue is None and output_queue is None:
            input_queue = MessageMiddlewareQueueRabbitMQ(MOM_HOST, INPUT_QUEUE)
            output_queue = MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_QUEUE)
        self.input_queue = input_queue
        self.output_queue = output_queue
        self.shutdown = False
        self.eof_by_client = {}  # Diccionario para rastrear EOF por cliente
        self.words_by_client = {}  # Diccionario para almacenar palabras por cliente
        self.flushed_clients = set()  # Conjunto para rastrear clientes ya enviados

    def process_data_message(self, body, ack, nack):
        try:
            result = from_bytes(body)
        except ValueError as error:
            logging.error(f"[JOIN] Tipo de mensaje inválido: {error}")
            nack()
            return

        if isinstance(result, EofResult):
            self.process_eof_message(body, ack, nack)
            return
        if isinstance(result, BatchResult):
            if not all(isinstance(item, WordCount) for item in result.results):
                logging.error("[JOIN] Batch contains a non-WordCount result")
                nack()
                return
            logging.info(f"[JOIN] Received BatchResult with {len(result.results)} items for client {result.client}")
            word_counts = result.results
        elif isinstance(result, WordCount):
            word_counts = [result]
        else:
            logging.error("[JOIN] Tipo de mensaje inesperado: %s", type(result).__name__)
            nack()
            return

        for word_count in word_counts:
            self._process_word_count(word_count)
        ack()

    def _process_word_count(self, word_count):
        client_id = word_count.client
        word = word_count.word
        if client_id in self.flushed_clients:
            return
        if client_id not in self.words_by_client:
            self.words_by_client[client_id] = {word: word_count}
        elif word not in self.words_by_client[client_id]:
            self.words_by_client[client_id][word] = word_count
        else:
            existing_word_count = self.words_by_client[client_id][word]
            self.words_by_client[client_id][word] = existing_word_count + word_count

    def process_eof_message(self, message, ack, nack):
        try:
            eof_result = EofResult.from_bytes(message)
        except Exception as e:
            logging.error(f"[JOIN] Error al procesar el mensaje EOF: {e}")
            nack()
            return

        ack()
        client_id = eof_result.client
        if client_id in self.flushed_clients:
            return
        self.eof_by_client[client_id] = self.eof_by_client.get(client_id, 0) + 1
        if self.eof_by_client[client_id] < UPSTREAM_AMOUNT:
            return
        # join/main.py — antes de mandar los resultados (línea ~77 después del barrier):
        logging.info(f"[JOIN] flushing {len(self.words_by_client.get(client_id, {}))} words for client {client_id}")
        words = self.words_by_client.get(client_id, {})
        # Consulta 3: Palabras compartidas por ambos idiomas
        shared_words = [
            word_count
            for word_count in words.values()
            if word_count.lang.get("en", 0) > 0 and word_count.lang.get("fr", 0) > 0
        ]

        # Consulta 4: Top 20 palabras más frecuentes por idioma
        top_20_words = sorted(
            words.values(), key=lambda wc: wc.count, reverse=True
        )[:20]
        logging.info(f"[JOIN] flush for {client_id}: {[w.word for w in top_20_words]}")
        # Enviar resultados al output_queue
        for word_count in shared_words:
            self.output_queue.send(SharedWord(word_count.client, word_count.word).to_tlv())

        for word_count in top_20_words:
            self.output_queue.send(Top20(word_count.client, word_count.word, word_count.count).to_tlv())

        self.output_queue.send(eof_result.to_tlv())
        del self.words_by_client[client_id]
        del self.eof_by_client[client_id]
        self.flushed_clients.add(client_id)

    def start(self):
        self.input_queue.start_consuming(self.process_data_message)

    def stop(self):
        if self.shutdown:
            return
        self.shutdown = True
        try:
            self.input_queue.stop_consuming()
        finally:
            self.input_queue.close()
            self.output_queue.close()

    def handle_sigterm(self, signum, frame):
        """Captura SIGTERM/SIGINT para un Graceful Quit."""
        logging.info(f"[JOIN] Señal {signum} recibida. Deteniendo servicios...")
        self.stop()


def main():
    logging.basicConfig(level=logging.INFO)
    join = Join()
    logging.info("[JOIN] Iniciado correctamente. Esperando conexiones/mensajes...")
    signal.signal(signal.SIGTERM, join.handle_sigterm)
    signal.signal(signal.SIGINT, join.handle_sigterm)
    try:
        join.start()
    except KeyboardInterrupt:
        logging.info("Year filter stopped by user")
    except Exception as e:
        logging.error(f"Error starting year filter: {e}")
    finally:
        join.stop()
    return 0


if __name__ == "__main__":
    main()

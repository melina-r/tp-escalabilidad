import logging
import os
import signal
import struct

from common import middleware
from common.persistence import StateStore
from common.persistence.utils import fsync_dir
from common.persistence.wal import CorruptRecordError
from common.protocol import partial_results
from common.utils.logger import setup_logging
from common.utils import heartbeat

ID = int(os.getenv("ID", "0"))
MOM_HOST = os.getenv("MOM_HOST", "localhost")
OUTPUT_QUEUE = os.getenv("OUTPUT_QUEUE", "mean_aggregation_queue")
UPSTREAM_AMOUNT = int(os.getenv("UPSTREAM_AMOUNT", "0"))
AGGREGATION_PREFIX = os.getenv("AGGREGATION_PREFIX", "mean_aggregation")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "100"))
STATE_DIR = os.getenv("STATE_DIR", "/state")
FINISHED_FILE = "finished.bin"

MEAN_STATE_HEADER = struct.Struct("!QQI")  # [ sum, n, cantidad de emisores ]
EMITTER = struct.Struct("!I")  # [ emitter_id ]


def eof_record_id(emitter_id: int) -> str:
    return f"eof/{emitter_id}"


class MeanState:
    """Estado persistente de un cliente (PersistentState del StateStore).

    Es una proyección del log: suma y cantidad de artículos hasta 2020, y los
    emisores de EOF vistos. Los artículos de 2021 en adelante no se guardan
    acá: la emisión final los relee del log.
    """

    def __init__(self, sum_=0, n=0, eof_emitters=()):
        self.sum = sum_
        self.n = n
        self.eof_emitters = set(eof_emitters)

    def apply(self, payload: bytes) -> None:
        """Aplica un mensaje crudo del log (BatchResult o EofResult en TLV)."""
        result = partial_results.from_bytes(payload)
        if isinstance(result, partial_results.BatchResult):
            for item in result.results:
                if item.year <= 2020:
                    self.sum += item.word_count
                    self.n += 1
        elif isinstance(result, partial_results.EofResult):
            self.eof_emitters.add(result.emitter_id)

    def is_complete(self, upstream_amount: int) -> bool:
        return len(self.eof_emitters) >= upstream_amount

    def to_bytes(self) -> bytes:
        emitters = sorted(self.eof_emitters)
        return MEAN_STATE_HEADER.pack(self.sum, self.n, len(emitters)) + b"".join(
            EMITTER.pack(e) for e in emitters
        )

    @staticmethod
    def from_bytes(data: bytes) -> "MeanState":
        if len(data) < MEAN_STATE_HEADER.size:
            raise CorruptRecordError("mean state shorter than its header")
        sum_, n, count = MEAN_STATE_HEADER.unpack_from(data)
        if len(data) != MEAN_STATE_HEADER.size + count * EMITTER.size:
            raise CorruptRecordError(f"mean state length {len(data)} does not match {count} emitters")
        emitters = [
            EMITTER.unpack_from(data, MEAN_STATE_HEADER.size + i * EMITTER.size)[0]
            for i in range(count)
        ]
        return MeanState(sum_, n, emitters)


class MeanAggregation:
    def __init__(self, input_exchange=None, output_queue=None, state_dir=None):
        self.input_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST,
            AGGREGATION_PREFIX,
            [f"{AGGREGATION_PREFIX}_{ID}"],
            queue_name=f"{AGGREGATION_PREFIX}_{ID}",
        ) if input_exchange is None else input_exchange
        self.output_queue = middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_QUEUE) if output_queue is None else output_queue
        self.state = {}
        self.eof_by_client = {}
        self.state_dir = state_dir or STATE_DIR
        self.clients = {}  # client_id -> (StateStore, MeanState)
        self.finished = set()
        self._recover_clients()

    def _recover_clients(self):
        """Recorre state_dir antes de consumir.

        - Con finished.bin: el cliente ya emitió. Se recuerda como terminado
          (sus mensajes redelivered se descartan) y se borra el resto de su
          estado, por si se cayó entre el ack del último EOF y la limpieza.
        - Sin finished.bin: se recupera. Si ya tiene todos los EOF, se cayó
          entre loguear el último EOF y escribir finished.bin; ese EOF va a
          volver como duplicado y descartarse, así que hay que terminarlo acá.
        """
        if not os.path.isdir(self.state_dir):
            return
        for client_id in os.listdir(self.state_dir):
            client_dir = os.path.join(self.state_dir, client_id)
            if not os.path.isdir(client_dir):
                continue
            if os.path.exists(os.path.join(client_dir, FINISHED_FILE)):
                self.finished.add(client_id)
                self._cleanup_client(client_dir)
                continue
            _, state = self._client(client_id)
            if state.is_complete(UPSTREAM_AMOUNT):
                self._finish_client(client_id)

    @staticmethod
    def _cleanup_client(client_dir):
        """Borra todo el estado del cliente salvo finished.bin."""
        for name in os.listdir(client_dir):
            if name != FINISHED_FILE:
                os.remove(os.path.join(client_dir, name))
        fsync_dir(client_dir)

    def _finish_client(self, client_id):
        """TODO: Emisión final y cierre del cliente. """
        raise NotImplementedError

    def _client(self, client_id):
        """Store y estado del cliente; la primera vez los recupera de disco
        (o arranca vacío si no hay nada)."""
        if client_id not in self.clients:
            store = StateStore(os.path.join(self.state_dir, client_id), keep_log=True)
            self.clients[client_id] = (store, store.recover(MeanState()))
        return self.clients[client_id]

    def _process_data(self, rec):
        logging.info(f"[MEAN_AGG] Procesando datos del cliente {rec.client}: {rec.word_count}")
        state = self.state.setdefault(rec.client, {"sum": 0, "n": 0, "buffer": []})
        if rec.year <= 2020:
            state["sum"] += rec.word_count
            state["n"] += 1
        else:
            state["buffer"].append((rec.url, rec.word_count))

    def _process_eof(self, client_id):
        logging.info("[MEAN_AGG] Received EOF")
        self.eof_by_client[client_id] = self.eof_by_client.get(client_id, 0) + 1
        if self.eof_by_client[client_id] < UPSTREAM_AMOUNT:
            return
        state = self.state.pop(client_id, {"sum": 0, "n": 0, "buffer": []})
        if state["n"] > 0:
            mean = state["sum"] / state["n"]

            for i, (url, count) in enumerate(state["buffer"]):
                if count > mean:
                    self.output_queue.send(partial_results.BatchResult(client_id, [partial_results.LongArticle(client_id, url, count)], f"mean_agg_{ID}/{i}").to_tlv())
        else:
            logging.warning(f"[MEAN_AGG] Client {client_id} without articles before 2020 - undefined mean")

        self.output_queue.send(partial_results.EofResult(client_id, emitter_id=ID).to_tlv())
        self.eof_by_client.pop(client_id, None)

    def process_message(self, body, ack, nack):
        try:
            result = partial_results.from_bytes(body)
        except ValueError:
            nack()
            return

        if isinstance(result, partial_results.BatchResult):
            if not all(
                isinstance(item, partial_results.ArticleWordCount)
                for item in result.results
            ):
                logging.error("Batch contains a non-ArticleWordCount result")
                nack()
                return
            for item in result.results:
                self._process_data(item)
        elif isinstance(result, partial_results.EofResult):
            self._process_eof(result.client)
        else:
            logging.error(f"Unknown result type: {type(result)}")
            nack()
            return

        ack()

    def handle_sigterm(self, signum, frame):
        self.input_exchange.add_callback_threadsafe(
            self.input_exchange.stop_consuming
        )

    def start(self):
        self.input_exchange.start_consuming(self.process_message)
        self.input_exchange.close()
        self.output_queue.close()


def main():
    setup_logging()
    aggregation_filter = MeanAggregation()
    signal.signal(signal.SIGTERM, aggregation_filter.handle_sigterm)
    signal.signal(signal.SIGINT, aggregation_filter.handle_sigterm)
    heartbeat.start()
    try:
        aggregation_filter.start()
    finally:
        heartbeat.stop()
    return 0


if __name__ == "__main__":
    main()

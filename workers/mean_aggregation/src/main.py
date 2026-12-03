import logging
import os
import signal
import struct

from common import middleware
from common.persistence.stateful_node import (
    EOF_RECORD_PREFIX,
    StatefulNode,
)
from common.persistence.wal import CorruptRecordError
from common.protocol import partial_results
from common.utils import heartbeat
from common.utils.logger import setup_logging

ID = int(os.getenv("ID", "0"))
MOM_HOST = os.getenv("MOM_HOST", "localhost")
OUTPUT_QUEUE = os.getenv("OUTPUT_QUEUE", "mean_aggregation_queue")
UPSTREAM_AMOUNT = int(os.getenv("UPSTREAM_AMOUNT", "0"))
AGGREGATION_PREFIX = os.getenv("AGGREGATION_PREFIX", "mean_aggregation")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "100"))
STATE_DIR = os.getenv("STATE_DIR", "/state")
CHECKPOINT_INTERVAL = int(os.getenv("CHECKPOINT_INTERVAL", "100"))

MEAN_STATE_HEADER = struct.Struct("!QQI")  # [ sum, n, cantidad de emisores ]
EMITTER = struct.Struct("!I")  # [ emitter_id ]


class MeanState:
    """Estado persistente de un cliente (PersistentState del StateStore).

    Es una proyección del log: suma y cantidad de artículos hasta 2020, emisores de
    EOF vistos y, por emisor, los batches prometidos y recibidos. Los artículos de 2021 en adelante no se guardan
    acá: la emisión final los relee del log.
    """

    def __init__(self, sum_=0, n=0, eof_emitters=(), expected=None, received=None):
        self.sum = sum_
        self.n = n
        self.eof_emitters = set(eof_emitters)
        self.expected = expected or {}
        self.received = received or {}

    def apply(self, payload: bytes) -> None:
        """Aplica un mensaje crudo del log (BatchResult o EofResult en TLV)."""
        result = partial_results.from_bytes(payload)
        if isinstance(result, partial_results.EofResult):
            self.eof_emitters.add(result.emitter_id)
            if result.emitted is not None:
                self.expected[result.emitter_id] = result.emitted
            return
        if isinstance(result, partial_results.BatchResult):
            if result.emitter_id >= 0 and result.batch_id is not None:
                self.received.setdefault(result.emitter_id, set()).add(result.batch_id)
            for item in result.results:
                if item.year <= 2020:
                    self.sum += item.word_count
                    self.n += 1

    def __str__(self):
        return f"sum={self.sum} n={self.n} eofs={sorted(self.eof_emitters)}"

    def is_complete(self, upstream_amount):
        if len(self.eof_emitters) < upstream_amount:
            return False
        return all(
            len(self.received.get(e, set())) >= n for e, n in self.expected.items()
        )

    def to_bytes(self) -> bytes:
        emitters = sorted(self.eof_emitters)
        parts = [MEAN_STATE_HEADER.pack(self.sum, self.n, len(emitters))]
        parts.extend(EMITTER.pack(e) for e in emitters)
        parts.append(EMITTER.pack(len(self.expected)))
        for e, n in self.expected.items():
            parts.append(EMITTER.pack(e) + EMITTER.pack(n))
        parts.append(EMITTER.pack(len(self.received)))
        for e, ids in self.received.items():
            parts.append(EMITTER.pack(e) + EMITTER.pack(len(ids)))
            for bid in ids:
                encoded = bid.encode("utf-8")
                parts.append(EMITTER.pack(len(encoded)) + encoded)
        return b"".join(parts)

    @staticmethod
    def from_bytes(data: bytes) -> "MeanState":
        if len(data) < MEAN_STATE_HEADER.size:
            raise CorruptRecordError("mean state shorter than its header")
        sum_, n, count = MEAN_STATE_HEADER.unpack_from(data)
        pos = MEAN_STATE_HEADER.size

        def take(fmt):
            nonlocal pos
            if pos + fmt.size > len(data):
                raise CorruptRecordError(f"mean state truncated at {pos}")
            value = fmt.unpack_from(data, pos)[0]
            pos += fmt.size
            return value

        emitters = [take(EMITTER) for _ in range(count)]
        expected = {}
        for _ in range(take(EMITTER)):
            e = take(EMITTER)
            expected[e] = take(EMITTER)
        received = {}
        for _ in range(take(EMITTER)):
            e = take(EMITTER)
            ids = set()
            for _ in range(take(EMITTER)):
                length = take(EMITTER)
                if pos + length > len(data):
                    raise CorruptRecordError(f"mean state id past end at {pos}")
                ids.add(data[pos : pos + length].decode("utf-8"))
                pos += length
            received[e] = ids
        if pos != len(data):
            raise CorruptRecordError(f"mean state has {len(data) - pos} trailing bytes")
        return MeanState(sum_, n, emitters, expected, received)


class MeanAggregation(StatefulNode):
    STATE_CLASS = MeanState
    KEEP_LOG = True  # la emisión final relee los artículos de 2021 en adelante
    LOG_TAG = "MEAN_AGG"

    def __init__(self, input_exchange=None, output_queue=None, state_dir=None):
        self.input_exchange = (
            middleware.MessageMiddlewareExchangeRabbitMQ(
                MOM_HOST,
                AGGREGATION_PREFIX,
                [f"{AGGREGATION_PREFIX}_{ID}"],
                queue_name=f"{AGGREGATION_PREFIX}_{ID}",
            )
            if input_exchange is None
            else input_exchange
        )
        self.output_queue = (
            middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_QUEUE)
            if output_queue is None
            else output_queue
        )
        super().__init__(state_dir or STATE_DIR)

    @property
    def upstream_amount(self):
        return UPSTREAM_AMOUNT

    @property
    def checkpoint_interval(self):
        return CHECKPOINT_INTERVAL

    def _valid_item(self, item):
        return isinstance(item, partial_results.ArticleWordCount)

    def _emit(self, client_id, store, state):
        emitted = 0
        if state.n > 0:
            emitted = self._emit_long_articles(client_id, store, state.sum / state.n)
        else:
            logging.warning(
                f"[MEAN_AGG] Client {client_id} without articles before 2020 - undefined mean"
            )
        self.output_queue.send(
            partial_results.EofResult(
                client_id, emitter_id=ID, emitted=emitted, stage="mean_aggregation"
            ).to_tlv()
        )

    def _emit_long_articles(self, client_id, store, mean):
        """Recorre el log en streaming y emite en batches los artículos de 2021
        en adelante que superan la media. En memoria hay a lo sumo un batch.
        Devuelve cuántos batches emitió."""
        batch, index = [], 0
        for record_id, payload in store.iter_log():
            if record_id.startswith(EOF_RECORD_PREFIX):
                continue
            results = partial_results.BatchResult.from_bytes(payload).results
            for item in results:
                if item.year >= 2021 and item.word_count > mean:
                    batch.append(
                        partial_results.LongArticle(
                            client_id, item.url, item.word_count
                        )
                    )
                    if len(batch) == BATCH_SIZE:
                        self._send_batch(client_id, batch, index)
                        batch, index = [], index + 1
        if batch:
            self._send_batch(client_id, batch, index)
            index += 1
        return index

    def _send_batch(self, client_id, items, index):
        self.output_queue.send(
            partial_results.BatchResult(
                client_id,
                items,
                f"mean_agg_{ID}/{index}",
                emitter_id=ID,
                stage="mean_aggregation",
            ).to_tlv()
        )

    def handle_sigterm(self, signum, frame):
        self.input_exchange.add_callback_threadsafe(self.input_exchange.stop_consuming)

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

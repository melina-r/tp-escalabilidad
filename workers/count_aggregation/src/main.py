import logging
import os
import signal

from common import middleware
from common.persistence.stateful_node import StatefulNode
from common.persistence.count_state import CountState
from common.protocol import partial_results
from common.utils.logger import setup_logging
from common.utils import heartbeat
from zlib import crc32

ID = int(os.getenv("ID", "0"))
MOM_HOST = os.getenv("MOM_HOST", "localhost")
OUTPUT_QUEUE = os.getenv("OUTPUT_QUEUE", "count_aggregation_queue")
UPSTREAM_AMOUNT = int(os.getenv("UPSTREAM_AMOUNT", "0"))
AGGREGATION_PREFIX = os.getenv("AGGREGATION_PREFIX", "count_aggregation")
BATCH_SIZE = int(os.getenv("COUNT_AGGREGATION_BATCH_SIZE", "100"))
OUTPUT_EXCHANGE = os.getenv("OUTPUT_EXCHANGE", "join")
JOIN_AMOUNT = int(os.getenv("JOIN_AMOUNT", "1"))
STATE_DIR = os.getenv("STATE_DIR", "/state")
CHECKPOINT_INTERVAL = int(os.getenv("CHECKPOINT_INTERVAL", "100"))


class CountAggregation(StatefulNode):
    STATE_CLASS = CountState
    LOG_TAG = "COUNT_AGG"

    def __init__(self, input_exchange=None, output_queue=None, state_dir=None):
        if BATCH_SIZE < 1:
            raise ValueError("COUNT_AGGREGATION_BATCH_SIZE must be greater than zero")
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
        self.output_exchange = (
            middleware.MessageMiddlewareExchangeRabbitMQ(MOM_HOST, OUTPUT_EXCHANGE, [])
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
        return isinstance(item, partial_results.WordCount)

    def _emit(self, client_id, store, state):
        """Palabras ordenadas en batches de tamaño fijo con IDs fijos: si se
        repite tras una caída salen los mismos mensajes y el Join los descarta."""
        logging.info(
            f"[COUNT_AGG_{ID}] flushing {len(state.words)} words for client {client_id}"
        )
        words = [
            partial_results.WordCount(client_id, word, count, {"en": en, "fr": fr})
            for word, (count, en, fr) in sorted(state.words.items())
        ]
        routing = f"join_{crc32(client_id.encode('utf-8')) % JOIN_AMOUNT}"
        count = 0
        for i, offset in enumerate(range(0, len(words), BATCH_SIZE)):
            batch = partial_results.BatchResult(
                client_id,
                words[offset : offset + BATCH_SIZE],
                f"count_agg_{ID}/{i}",
                emitter_id=ID,
            )
            self.output_exchange.send(batch.to_tlv(), routing_key=routing)
            count += 1
        self.output_exchange.send(
            partial_results.EofResult(client_id, emitter_id=ID, emitted=count).to_tlv(),
            routing_key=routing,
        )

    def _forward_abort(self, client_id):
        routing = f"join_{crc32(client_id.encode('utf-8')) % JOIN_AMOUNT}"
        self.output_exchange.send(
            partial_results.ClientAborted(client_id).to_tlv(), routing_key=routing
        )

    def handle_sigterm(self, signum, frame):
        self.input_exchange.add_callback_threadsafe(self.input_exchange.stop_consuming)

    def start(self):
        self.input_exchange.start_consuming(self.process_message)
        self.input_exchange.close()
        self.output_exchange.close()


def main():
    setup_logging()
    aggregation_filter = CountAggregation()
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

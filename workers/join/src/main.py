import logging
import os
import signal

from common.middleware.middleware_rabbitmq import MessageMiddlewareQueueRabbitMQ
from common.middleware.middleware_rabbitmq import MessageMiddlewareExchangeRabbitMQ
from common.persistence.count_state import CountState
from common.persistence.stateful_node import StatefulNode
from common.protocol.partial_results import (
    BatchResult,
    ClientAborted,
    EofResult,
    SharedWord,
    Top20,
    WordCount,
)
from common.utils.logger import setup_logging
from common.utils import heartbeat

MOM_HOST = os.environ.get("MOM_HOST", "localhost")
OUTPUT_QUEUE = os.environ.get("OUTPUT_QUEUE", "join_output")  # gateway input
UPSTREAM_AMOUNT = int(os.environ.get("UPSTREAM_AMOUNT", "1"))
ID = int(os.environ.get("ID", "0"))
INPUT_EXCHANGE = os.environ.get("INPUT_EXCHANGE", "join_input")
STATE_DIR = os.environ.get("STATE_DIR", "/state")
CHECKPOINT_INTERVAL = int(os.environ.get("CHECKPOINT_INTERVAL", "100"))
TOP_AMOUNT = 20


class Join(StatefulNode):
    STATE_CLASS = CountState
    LOG_TAG = "JOIN"

    def __init__(self, input_queue=None, output_queue=None, state_dir=None):
        if input_queue is None and output_queue is None:
            input_queue = MessageMiddlewareExchangeRabbitMQ(
                MOM_HOST, INPUT_EXCHANGE, [f"join_{ID}"], queue_name=f"join_{ID}"
            )
            output_queue = MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_QUEUE)
        self.input_queue = input_queue
        self.output_queue = output_queue
        super().__init__(state_dir or STATE_DIR)

    @property
    def upstream_amount(self):
        return UPSTREAM_AMOUNT

    @property
    def checkpoint_interval(self):
        return CHECKPOINT_INTERVAL

    def _valid_item(self, item):
        return isinstance(item, WordCount)

    def _emit(self, client_id, store, state):
        """SharedWords y Top20, con orden total e IDs fijos:
        si se repite tras una caída salen los mismos mensajes."""
        logging.info(f"[JOIN] flushing {len(state.words)} words for client {client_id}")
        shared = sorted(
            word for word, (_, en, fr) in state.words.items() if en > 0 and fr > 0
        )
        top = sorted(
            state.words.items(), key=lambda item: (-item[1][0], item[0])
        )[:TOP_AMOUNT]
        results = [SharedWord(client_id, word) for word in shared] + [
            Top20(client_id, word, counts[0]) for word, counts in top
        ]
        for i, item in enumerate(results):
            self.output_queue.send(BatchResult(client_id, [item], f"join_{ID}/{i}", emitter_id=ID, stage="join").to_tlv())
        self.output_queue.send(EofResult(client_id, emitter_id=ID, emitted=len(results), stage="join").to_tlv())

    def _propagate_abort(self, client_id):
        self.output_queue.send(ClientAborted(client_id).to_tlv())

    def handle_sigterm(self, signum, frame):
        logging.info(f"[JOIN] Señal {signum} recibida. Deteniendo servicios...")
        self.input_queue.add_callback_threadsafe(self.input_queue.stop_consuming)

    def start(self):
        self.input_queue.start_consuming(self.process_message)
        self.input_queue.close()
        self.output_queue.close()


def main():
    setup_logging()
    join = Join()
    signal.signal(signal.SIGTERM, join.handle_sigterm)
    signal.signal(signal.SIGINT, join.handle_sigterm)
    heartbeat.start()
    try:
        join.start()
    finally:
        heartbeat.stop()
    return 0


if __name__ == "__main__":
    main()

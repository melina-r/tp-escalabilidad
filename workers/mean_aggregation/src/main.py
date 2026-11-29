import logging
import os
import signal

from common import middleware
from common.protocol import partial_results
from common.utils.logger import setup_logging
from common.utils import heartbeat

ID = int(os.getenv("ID", "0"))
MOM_HOST = os.getenv("MOM_HOST", "localhost")
OUTPUT_QUEUE = os.getenv("OUTPUT_QUEUE", "mean_aggregation_queue")
UPSTREAM_AMOUNT = int(os.getenv("UPSTREAM_AMOUNT", "0"))
AGGREGATION_PREFIX = os.getenv("AGGREGATION_PREFIX", "mean_aggregation")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "100"))


class MeanAggregation:
    def __init__(self, input_exchange=None, output_queue=None):
        self.input_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST,
            AGGREGATION_PREFIX,
            [f"{AGGREGATION_PREFIX}_{ID}"],
            queue_name=f"{AGGREGATION_PREFIX}_{ID}",
        ) if input_exchange is None else input_exchange
        self.output_queue = middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_QUEUE) if output_queue is None else output_queue
        self.state = {}
        self.eof_by_client = {}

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

import logging
import os
import signal

from common import middleware
from common.protocol import partial_results
from common.utils.logger import setup_logging
from common.utils import heartbeat

ID = int(os.getenv("ID", "0"))
MOM_HOST = os.getenv("MOM_HOST", "localhost")
OUTPUT_QUEUE = os.getenv("OUTPUT_QUEUE", "count_aggregation_queue")
UPSTREAM_AMOUNT = int(os.getenv("UPSTREAM_AMOUNT", "0"))
AGGREGATION_PREFIX = os.getenv("AGGREGATION_PREFIX", "count_aggregation")
BATCH_SIZE = int(os.getenv("COUNT_AGGREGATION_BATCH_SIZE", "100"))


class CountAggregation:
    def __init__(self, input_exchange=None, output_queue=None):
        if BATCH_SIZE < 1:
            raise ValueError("COUNT_AGGREGATION_BATCH_SIZE must be greater than zero")
        self.input_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST,
            AGGREGATION_PREFIX,
            [f"{AGGREGATION_PREFIX}_{ID}"],
            queue_name=f"{AGGREGATION_PREFIX}_{ID}",
        ) if input_exchange is None else input_exchange
        self.output_queue = middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_QUEUE) if output_queue is None else output_queue
        self.merged = {}
        self.eof_by_client = {}

    def _process_data(self, wc):
        logging.info(f"[COUNT_AGG] Procesando datos del cliente {wc.client}: {wc.word}")
        key = (wc.client, wc.word)
        self.merged[key] = self.merged.get(
            key, partial_results.WordCount(wc.client, wc.word, 0)
        ) + wc

    def _process_eof(self, client_id):
        logging.info("Received EOF")
        self.eof_by_client[client_id] = self.eof_by_client.get(client_id, 0) + 1
        if self.eof_by_client[client_id] < UPSTREAM_AMOUNT:
            return
        # count_aggregation — en _process_eof, loguear cuántas palabras emite:
        logging.info(f"[COUNT_AGG_{ID}] flushing {len(self.merged)} words for client {client_id}")
        words = sorted((wc for (c_id, _), wc in self.merged.items() if c_id == client_id), key=lambda wc: wc.word)
        
        for i, offset in enumerate(range(0, len(words), BATCH_SIZE)):
            batch = partial_results.BatchResult(
                client_id, words[offset : offset + BATCH_SIZE], f"count_agg_{ID}/{i}"
            )
            self.output_queue.send(batch.to_tlv())
        for key in [key for key in self.merged if key[0] == client_id]:
            del self.merged[key]
        self.output_queue.send(partial_results.EofResult(client_id, emitter_id=ID).to_tlv())
        self.eof_by_client.pop(client_id, None)

    def process_message(self, body, ack, nack):
        try:
            result = partial_results.from_bytes(body)
        except ValueError as e:
            nack()
            return

        if isinstance(result, partial_results.BatchResult):
            if not all(
                isinstance(item, partial_results.WordCount)
                for item in result.results
            ):
                logging.error("Batch contains a non-WordCount result")
                nack()
                return
            for item in result.results:
                self._process_data(item)
        elif isinstance(result, partial_results.WordCount):
            self._process_data(result)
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

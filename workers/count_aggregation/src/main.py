import logging
import signal
import sys
import time
import os
from common import middleware
from common.protocol import partial_results

ID = int(os.environ["ID"])                      
MOM_HOST = os.environ["MOM_HOST"]
OUTPUT_QUEUE = os.environ["OUTPUT_QUEUE"]       
UPSTREAM_AMOUNT = int(os.environ["UPSTREAM_AMOUNT"]) 
AGGREGATION_PREFIX = os.environ["AGGREGATION_PREFIX"]

class CountAggregation:
    def __init__(self):
        self.input_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, AGGREGATION_PREFIX, [f"{AGGREGATION_PREFIX}_{ID}"]
        )
        self.output_queue = middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_QUEUE)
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
        for (c_id, _), wc in list(self.merged.items()):
            if c_id == client_id:
                self.output_queue.send(wc.to_tlv())
                del self.merged[(c_id, _)]
        self.output_queue.send(partial_results.EofResult(client_id).to_tlv())
        self.eof_by_client.pop(client_id, None)

    def process_messsage(self, body, ack, nack):
        try:
            result = partial_results.from_bytes(body)
        except ValueError as e:
            nack()
            return
        
        if isinstance(result, partial_results.WordCount):
            self._process_data(result)
        elif isinstance(result, partial_results.EofResult):
            self._process_eof(result.client)
        else:
            logging.error(f"Unknown result type: {type(result)}")
            nack()
            return
        
        ack()

    def handle_sigterm(self, signum, frame):
        self.input_exchange.connection.add_callback_threadsafe(
            self.input_exchange.stop_consuming
        )

    def start(self):
        self.input_exchange.start_consuming(self.process_messsage)
        self.input_exchange.close()
        self.output_queue.close()
        

def main():
    logging.basicConfig(level=logging.INFO)
    aggregation_filter = CountAggregation()
    signal.signal(signal.SIGTERM, aggregation_filter.handle_sigterm)
    signal.signal(signal.SIGINT, aggregation_filter.handle_sigterm)
    aggregation_filter.start()
    return 0


if __name__ == "__main__":
    main()
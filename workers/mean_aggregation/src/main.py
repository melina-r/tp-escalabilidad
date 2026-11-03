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

class MeanAggregation:
    def __init__(self):
        self.input_exchange = middleware.MessageMiddlewareExchangeRabbitMQ(
            MOM_HOST, AGGREGATION_PREFIX, [f"{AGGREGATION_PREFIX}_{ID}"]
        )
        self.output_queue = middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, OUTPUT_QUEUE)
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
            
            for url, count in state["buffer"]:
                if count > mean:
                    self.output_queue.send(partial_results.LongArticle(client_id, url, count).to_tlv())
        else:
            logging.warning(f"[MEAN_AGG] Client {client_id} without articles before 2020 - undefined mean")

        self.output_queue.send(partial_results.EofResult(client_id).to_tlv())
        self.eof_by_client.pop(client_id, None)

    def process_messsage(self, body, ack, nack):
        try:
            result = partial_results.from_bytes(body)
        except ValueError as e:
            nack()
            return
        
        if isinstance(result, partial_results.ArticleWordCount):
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
    aggregation_filter = MeanAggregation()
    signal.signal(signal.SIGTERM, aggregation_filter.handle_sigterm)
    signal.signal(signal.SIGINT, aggregation_filter.handle_sigterm)
    aggregation_filter.start()
    return 0


if __name__ == "__main__":
    main()
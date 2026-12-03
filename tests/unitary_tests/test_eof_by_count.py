"""Cierre de clientes por conteo de batches, sin token EOF.

Escenario: dos réplicas de WordCounter comparten la cola de entrada y alimentan
dos particiones de CountAggregation (cola privada cada una). El Gateway mandó
N batches y un EOF con total=N.

Se verifica que:
- ninguna réplica republica nada en su propia cola (no hay busy wait), aunque
  la otra réplica esté caída;
- una partición no cierra hasta tener los N batches, aunque el EOF llegue antes
  que el último (el caso de la réplica que muere con un batch sin ackear);
- un cliente cuyos batches quedan todos vacíos igual termina.
"""
import pytest

from common.protocol.partial_results import (
    SHARED_EMITTER_ID,
    BatchResult,
    CleanedWords,
    EofResult,
    WordCount,
)
from tests.utils.fakes import FakeAckHandler, FakeQueue
from workers.count_aggregation.src.main import CountAggregation
from workers.word_counter.src.main import WordCounter

CLIENT = "c1"
PARTITIONS = 2


@pytest.fixture(autouse=True)
def one_logical_emitter(monkeypatch):
    # Cada partición recibe de "un único emisor": la etapa stateless entera.
    monkeypatch.setattr("workers.count_aggregation.src.main.UPSTREAM_AMOUNT", 1)


def _cleaned_batch(seq, words):
    item = CleanedWords(CLIENT, "en", f"u{seq}", 2019, words)
    return BatchResult(CLIENT, [item], f"gateway/{seq}.0", emitter_id=SHARED_EMITTER_ID).to_tlv()


def _eof(total):
    return EofResult(CLIENT, emitter_id=SHARED_EMITTER_ID, emitted=total).to_tlv()


class Pipeline:
    """WordCounter x2 (cola compartida) -> CountAggregation x2 (cola privada)."""

    def __init__(self, tmp_path):
        self.partition_queues = [FakeQueue() for _ in range(PARTITIONS)]
        self.replicas = []
        for _ in range(2):
            replica = WordCounter(output_queue=FakeQueue(), input_queue=FakeQueue())
            replica.data_output_exchange = self.partition_queues
            self.replicas.append(replica)
        self.aggregations = [
            CountAggregation(FakeQueue(), FakeQueue(), state_dir=str(tmp_path / f"p{i}"))
            for i in range(PARTITIONS)
        ]
        self._delivered = [0] * PARTITIONS

    def process(self, replica, body):
        handler = FakeAckHandler()
        self.replicas[replica].process_data_message(body, handler.ack, handler.nack)
        assert handler.acked and not handler.nacked

    def deliver(self):
        """Entrega a cada partición lo que todavía no consumió, en orden."""
        for i, (queue, aggregation) in enumerate(zip(self.partition_queues, self.aggregations)):
            for body in queue.sent_bytes[self._delivered[i]:]:
                handler = FakeAckHandler()
                aggregation.process_message(body, handler.ack, handler.nack)
                assert handler.acked
            self._delivered[i] = len(queue.sent_bytes)

    def finished(self):
        return [CLIENT in a.finished for a in self.aggregations]

    def counts(self):
        """Palabra -> total emitido por todas las particiones."""
        totals = {}
        for aggregation in self.aggregations:
            for message in aggregation.output_exchange.sent_objects:
                if isinstance(message, BatchResult):
                    for item in message.results:
                        assert isinstance(item, WordCount)
                        totals[item.word] = totals.get(item.word, 0) + item.count
        return totals

    def republished(self):
        return sum(len(r.input_queue.sent_bytes) for r in self.replicas)


def test_eof_before_last_batch_waits_for_it_and_nothing_spins(tmp_path):
    """La réplica 1 muere con el batch 2 sin ackear; la 0 procesa el resto y el
    EOF. Nadie republica nada y las particiones esperan el batch faltante, que
    llega recién cuando la réplica 1 vuelve y lo reprocesa."""
    pipeline = Pipeline(tmp_path)
    batches = [_cleaned_batch(0, ["hotel", "palace"]), _cleaned_batch(1, ["hotel"]),
               _cleaned_batch(2, ["castle", "palace"])]

    pipeline.process(0, batches[0])
    pipeline.process(0, batches[1])
    # batches[2] lo tenía la réplica 1, que murió sin ackear: vuelve a la cola.
    pipeline.process(0, _eof(3))
    pipeline.deliver()

    assert pipeline.republished() == 0
    assert pipeline.finished() == [False, False]

    pipeline.process(1, batches[2])  # la réplica 1 reinicia y lo procesa
    pipeline.deliver()

    assert pipeline.finished() == [True, True]
    assert pipeline.counts() == {"hotel": 2, "palace": 2, "castle": 1}
    assert pipeline.republished() == 0


def test_redelivered_batch_and_eof_are_counted_once(tmp_path):
    """Una réplica muere después de publicar y antes de ackear: el mensaje se
    reprocesa y sale duplicado. El receptor lo deduplica por ID."""
    pipeline = Pipeline(tmp_path)
    batch = _cleaned_batch(0, ["hotel"])

    pipeline.process(0, batch)
    pipeline.process(1, batch)  # reentrega
    pipeline.process(0, _eof(2))
    pipeline.process(1, _eof(2))  # reentrega
    pipeline.deliver()
    assert pipeline.finished() == [False, False]  # falta el batch 1

    pipeline.process(0, _cleaned_batch(1, ["palace"]))
    pipeline.deliver()
    assert pipeline.finished() == [True, True]
    assert pipeline.counts() == {"hotel": 1, "palace": 1}


def test_client_whose_batches_are_all_empty_still_finishes(tmp_path):
    pipeline = Pipeline(tmp_path)
    pipeline.process(0, _cleaned_batch(0, []))
    pipeline.process(1, _cleaned_batch(1, []))
    pipeline.process(0, _eof(2))
    pipeline.deliver()

    assert pipeline.finished() == [True, True]
    assert pipeline.counts() == {}


def test_every_partition_receives_one_batch_per_input_batch(tmp_path):
    """Aunque todas las palabras caigan en una partición, la otra recibe un
    batch vacío con el mismo seq: si no, se quedaría esperando para siempre."""
    pipeline = Pipeline(tmp_path)
    pipeline.process(0, _cleaned_batch(0, ["hotel"]))

    for i, queue in enumerate(pipeline.partition_queues):
        [batch] = queue.sent_objects
        assert batch.batch_id == f"gateway/0.0.{i}"
        assert batch.emitter_id == SHARED_EMITTER_ID
    assert sorted(len(q.sent_objects[0].results) for q in pipeline.partition_queues) == [0, 1]

"""
EOF token barrier unit tests.

El EOF circula como token por la cola de entrada compartida hasta que todas las
réplicas de la etapa lo vieron. Cada réplica cierra un cliente cuando vio un
token de cada réplica de upstream.
"""
import pytest

from common.protocol.partial_results import EofResult, from_bytes
from common.utils.eof_token import EofTokenBarrier
from tests.utils.fakes import FakeQueue


def test_eof_seen_roundtrips_through_tlv():
    eof = EofResult("client_1", seen=[2, 0])

    decoded = from_bytes(eof.to_tlv())

    assert isinstance(decoded, EofResult)
    assert decoded.client == "client_1"
    assert decoded.seen == {0, 2}


def test_fresh_eof_has_no_seen_replicas():
    assert from_bytes(EofResult("client_1").to_tlv()).seen == set()


def test_first_sight_finishes_client_and_republishes_token():
    queue = FakeQueue()
    barrier = EofTokenBarrier(0, 3, 1, queue)
    finished = []

    barrier.on_token(EofResult("client_1"), finished.append)

    assert finished == ["client_1"]
    [token] = queue.sent_objects
    assert token.seen == {0}


def test_already_seen_token_is_only_republished():
    queue = FakeQueue()
    barrier = EofTokenBarrier(0, 3, 1, queue)
    finished = []

    barrier.on_token(EofResult("client_1", seen=[0]), finished.append)

    assert finished == []
    [token] = queue.sent_objects
    assert token.seen == {0}


def test_token_is_dropped_once_every_replica_saw_it():
    queue = FakeQueue()
    barrier = EofTokenBarrier(2, 3, 1, queue)
    finished = []

    barrier.on_token(EofResult("client_1", seen=[0, 1]), finished.append)

    assert finished == ["client_1"]
    assert queue.sent_objects == []


def test_single_replica_never_republishes():
    queue = FakeQueue()
    barrier = EofTokenBarrier(0, 1, 1, queue)
    finished = []

    barrier.on_token(EofResult("client_1"), finished.append)

    assert finished == ["client_1"]
    assert queue.sent_objects == []


def test_client_finishes_only_after_one_token_per_upstream_replica():
    queue = FakeQueue()
    barrier = EofTokenBarrier(0, 2, 3, queue)
    finished = []

    barrier.on_token(EofResult("client_1", emitter_id=0), finished.append)
    barrier.on_token(EofResult("client_1", emitter_id=1), finished.append)
    assert finished == []

    # Un token que esta réplica ya vio no cuenta de nuevo.
    barrier.on_token(EofResult("client_1", seen=[0]), finished.append)
    assert finished == []

    barrier.on_token(EofResult("client_1", seen=[1], emitter_id=2), finished.append)
    assert finished == ["client_1"]


def test_clients_are_tracked_independently():
    queue = FakeQueue()
    barrier = EofTokenBarrier(0, 1, 2, queue)
    finished = []

    barrier.on_token(EofResult("client_1", emitter_id=0), finished.append)
    barrier.on_token(EofResult("client_2", emitter_id=0), finished.append)
    barrier.on_token(EofResult("client_2", emitter_id=1), finished.append)

    assert finished == ["client_2"]


def test_token_visits_every_replica_through_shared_queue():
    """Simula N réplicas consumiendo de una cola compartida en orden FIFO."""
    replicas = 3
    shared_queue = FakeQueue()
    finished = {i: [] for i in range(replicas)}
    barriers = [EofTokenBarrier(i, replicas, 1, shared_queue) for i in range(replicas)]

    shared_queue.send(EofResult("client_1", emitter_id=0).to_tlv())
    # Reparto adverso: la réplica 0 recibe el token varias veces seguidas.
    consumers = iter([0, 0, 0, 1, 1, 2])
    while shared_queue.sent_bytes:
        token = from_bytes(shared_queue.sent_bytes.pop(0))
        replica = next(consumers)
        barriers[replica].on_token(token, finished[replica].append)

    assert finished == {0: ["client_1"], 1: ["client_1"], 2: ["client_1"]}

def test_barrier_recovers_emitter_count_after_crash(tmp_path):
    """Un nodo que revive retoma el conteo de EOFs donde quedó."""
    state_dir = str(tmp_path)
    barrier = EofTokenBarrier(0, 1, 3, FakeQueue(), state_dir=state_dir)
    finished = []

    barrier.on_token(EofResult("client_1", emitter_id=0), finished.append)
    barrier.on_token(EofResult("client_1", emitter_id=1), finished.append)
    assert finished == []

    # "Crash + restart": instancia nueva sobre el mismo state_dir.
    revived = EofTokenBarrier(0, 1, 3, FakeQueue(), state_dir=state_dir)
    revived.on_token(EofResult("client_1", emitter_id=2), finished.append)

    assert finished == ["client_1"]


def test_barrier_does_not_double_count_emitter_seen_before_crash(tmp_path):
    """Un token ya contado que se re-entrega tras el crash no suma de más."""
    state_dir = str(tmp_path)
    barrier = EofTokenBarrier(0, 1, 2, FakeQueue(), state_dir=state_dir)
    finished = []

    barrier.on_token(EofResult("client_1", emitter_id=0), finished.append)

    revived = EofTokenBarrier(0, 1, 2, FakeQueue(), state_dir=state_dir)
    revived.on_token(EofResult("client_1", emitter_id=0), finished.append)  # duplicado
    assert finished == []

    revived.on_token(EofResult("client_1", emitter_id=1), finished.append)
    assert finished == ["client_1"]


def test_crash_while_emitting_keeps_upstream_eofs(tmp_path):
    from common.protocol.partial_results import EofResult

    def crash(client_id):
        raise RuntimeError("caída al emitir")

    def barrier():
        return EofTokenBarrier(0, 1, 2, None, state_dir=str(tmp_path))

    first = barrier()
    first.on_token(EofResult("c1", emitter_id=0), crash)
    with pytest.raises(RuntimeError):
        first.on_token(EofResult("c1", emitter_id=1), crash)

    finished = []
    barrier().on_token(EofResult("c1", emitter_id=1), finished.append)  # redelivery
    assert finished == ["c1"]


def test_state_file_is_removed_once_no_client_is_pending(tmp_path):
    """Criterio de cleanup: el archivo de estado se borra al no quedar clientes."""
    barrier = EofTokenBarrier(0, 1, 1, FakeQueue(), state_dir=str(tmp_path))

    barrier.on_token(EofResult("client_1", emitter_id=0), lambda _c: None)

    assert list(tmp_path.iterdir()) == []

@pytest.mark.parametrize(
    "replica_id, replica_amount, upstream_amount",
    [(0, 0, 1), (0, 1, 0), (1, 1, 1), (-1, 2, 1)],
)
def test_invalid_configuration_is_rejected(replica_id, replica_amount, upstream_amount):
    with pytest.raises(ValueError):
        EofTokenBarrier(replica_id, replica_amount, upstream_amount, FakeQueue())

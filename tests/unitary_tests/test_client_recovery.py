"""Cliente real contra el código real de sesiones del gateway, con caídas."""
import csv
import importlib
import os
import socket
import sys
import threading

import pytest

pa = pytest.importorskip("pyarrow")
import pyarrow.parquet as pq

from client.src import main as client_main
from common.protocol import external_protocol as ext
from common.protocol import partial_results
from common.protocol.partial_results import BatchResult, EofResult, SharedWord

BATCHES = 6


class Crash(BaseException):
    """Muerte del cliente: no la atrapa ningún except Exception."""


class FakeGateway:
    """Gateway sin Pool ni RabbitMQ: cada artículo vuelve como SharedWord con su name."""

    def __init__(self, module, published):
        self.module = module
        self.published = published
        self.seen = module.recover_clients()
        self.sessions = {}
        self.server = socket.create_server(("127.0.0.1", 0))
        self.port = self.server.getsockname()[1]
        module.MessageMiddlewareQueueRabbitMQ = lambda host, name: self
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                sock, _ = self.server.accept()
            except OSError:
                return
            try:
                client_id = self.module.open_session(sock, self.sessions, self.seen)
            except (OSError, EOFError, ValueError):
                sock.close()
                continue
            if client_id is not None:
                # dup: como el proceso hijo, que tiene su propio descriptor
                threading.Thread(
                    target=self.module.handle_client_request,
                    args=(sock.dup(), client_id), daemon=True,
                ).start()

    def send(self, message):
        self.published.append(message)
        result = partial_results.from_bytes(message)
        if isinstance(result, EofResult):
            outputs = [EofResult(result.client, emitter_id=0, stage="join")]
        else:
            outputs = [BatchResult(
                result.client,
                [SharedWord(result.client, a.name) for a in result.results],
                result.batch_id,
            )]
        for output in outputs * 2:  # el pipeline duplica todo
            self.module.consume_result(output.to_tlv(), lambda: None, self.seen)

    def close(self):
        pass

    def crash(self):
        self.server.close()
        for session in list(self.sessions.values()):
            self.module._shutdown_socket(session["socket"])
        for client in self.seen.values():
            with client.cond:
                client.dropped = True  # un proceso muerto no escribe más
                client.store.close()


@pytest.fixture
def env(monkeypatch, tmp_path):
    for name in ("MOM_HOST", "INPUT_QUEUE", "OUTPUT_QUEUE"):
        monkeypatch.setenv(name, "x")
    monkeypatch.syspath_prepend("gateway/src")
    sys.modules.pop("gateway.src.main", None)
    module = importlib.import_module("gateway.src.main")
    monkeypatch.setattr(module, "QUERY_COUNT", 1)
    monkeypatch.setattr(module, "BATCH_SIZE", 2)
    monkeypatch.setattr(module, "STATE_DIR", str(tmp_path / "gateway"))
    monkeypatch.setattr(module.signal, "signal", lambda *args: None)

    columns = ["abstract", "date_created", "date_modified", "in_language", "url"]
    data = {c: ["x"] * BATCHES * 2 for c in columns}
    data["name"] = [f"n{i}" for i in range(BATCHES * 2)]
    dataset = tmp_path / "data.parquet"
    pq.write_table(pa.table(data), dataset)

    monkeypatch.setattr(client_main, "INPUT_FILE", str(dataset))
    monkeypatch.setattr(client_main, "OUTPUT_DIR", str(tmp_path / "out"))
    monkeypatch.setattr(client_main, "SERVER_HOST", "127.0.0.1")
    monkeypatch.setattr(client_main, "RECONNECT_DELAY", 0.01)
    monkeypatch.setattr(client_main, "SEQ_SAVE_EVERY", 4)

    class Env:
        published = []
        state_dir = str(tmp_path / "client")
        gateway_state_dir = str(tmp_path / "gateway")

        def start_gateway(self):
            self.gateway = FakeGateway(module, self.published)
            monkeypatch.setattr(client_main, "SERVER_PORT", self.gateway.port)

        def restart_gateway(self):
            self.gateway.crash()
            self.start_gateway()

        def client(self):
            self.state = client_main.RunState(self.state_dir, str(dataset))
            return client_main.Client(self.state)

        def kill_client(self, client):
            client._shutdown()
            client._close_socket()
            self.state.wal.close()

        def assert_exactly_once(self):
            with open(tmp_path / "out" / "shared_words.csv", newline="", encoding="utf-8") as f:
                rows = [row[0] for row in csv.reader(f)][1:]
            assert rows == [f"n{i}" for i in range(BATCHES * 2)]
            assert os.listdir(self.state_dir) == []
            assert os.listdir(self.gateway_state_dir) == []

    env = Env()
    env.start_gateway()
    yield env
    env.gateway.crash()


def test_run_without_failures_and_new_id_each_run(env):
    ids = set()
    for _ in range(2):
        client = env.client()
        ids.add(env.state.run["run_id"])
        client.run()
        env.assert_exactly_once()
    assert len(ids) == 2


def _crash_client_at(env, monkeypatch, owner, name, call, after):
    """El cliente muere en la llamada número `call` a owner.name, antes o después
    de que haga efecto."""
    client = env.client()
    target = env.state if owner == "state" else client
    original, calls = getattr(target, name), []

    def crashing(*args, **kwargs):
        calls.append(1)
        if len(calls) != call:
            return original(*args, **kwargs)
        if after:
            original(*args, **kwargs)
        raise Crash()

    monkeypatch.setattr(target, name, crashing)
    with pytest.raises(Crash):
        client.run()
    env.kill_client(client)
    env.client().run()
    env.assert_exactly_once()


@pytest.mark.parametrize("after", [False, True])
@pytest.mark.parametrize("owner,name,call", [
    ("state", "add_results", 1),
    ("state", "add_results", 4),
    ("client", "_write_outputs", 1),
    ("client", "_connect", 1),
    ("client", "_connect", 2),   # la confirmación done=True
    ("state", "clear", 1),
])
def test_client_crash(env, monkeypatch, owner, name, call, after):
    _crash_client_at(env, monkeypatch, owner, name, call, after)


def test_torn_wal_record_is_received_again(env, monkeypatch):
    client = env.client()
    original, calls = env.state.add_results, []

    def torn(results):
        calls.append(1)
        if len(calls) < 3:
            return original(results)
        with open(env.state.wal_path, "ab") as file:
            file.write(b"\x00\x00\x00\x50medio registro")
        raise Crash()

    monkeypatch.setattr(env.state, "add_results", torn)
    with pytest.raises(Crash):
        client.run()
    env.kill_client(client)
    env.client().run()
    env.assert_exactly_once()


@pytest.mark.parametrize("call", range(1, BATCHES + 1))
def test_gateway_crash_while_receiving(env, monkeypatch, call):
    client = env.client()
    original, calls = env.state.add_results, []

    def crashing(results):
        calls.append(1)
        if len(calls) == call:
            env.restart_gateway()
        original(results)

    monkeypatch.setattr(env.state, "add_results", crashing)
    client.run()
    env.assert_exactly_once()


def test_gateway_crash_after_publishing_before_ack(env, monkeypatch):
    original, calls = FakeGateway.send, []

    def crashing(self, message):
        original(self, message)
        calls.append(1)
        if len(calls) == 3:
            env.restart_gateway()
            raise OSError("muerto antes del ACK")

    monkeypatch.setattr(FakeGateway, "send", crashing)
    env.client().run()
    ids = [getattr(partial_results.from_bytes(m), "batch_id", None) for m in env.published]
    assert ids.count("gateway/2") == 2  # se resubió con el mismo id
    env.assert_exactly_once()


def test_both_crash(env, monkeypatch):
    client = env.client()

    def crash(results):
        env.restart_gateway()
        raise Crash()

    monkeypatch.setattr(env.state, "add_results", crash)
    with pytest.raises(Crash):
        client.run()
    env.kill_client(client)
    env.client().run()
    env.assert_exactly_once()


def test_resume_skips_batches_already_uploaded(env):
    env.client()
    env.state.run.update(batch_size=2, next_seq=4)
    env.state.save()
    # Los primeros batches ya los había subido la corrida anterior.
    state = client_main.RunState(env.state_dir, client_main.INPUT_FILE)
    sent = []
    client = client_main.Client(state)
    client._send_and_wait = lambda msg_type, *args: sent.append(args[:1])
    client._upload()
    # El cierre lleva el total de batches (6), no solo los que subió esta corrida.
    assert sent == [(4,), (5,), (6,)] and state.run["uploaded"]


def test_batch_size_is_kept_across_connections(env, monkeypatch):
    client = env.client()
    original = env.state.add_results

    def crashing(results):
        original(results)
        monkeypatch.setattr(env.state, "add_results", original)
        env.gateway.module.BATCH_SIZE = 5
        env.restart_gateway()

    monkeypatch.setattr(env.state, "add_results", crashing)
    client.run()
    env.assert_exactly_once()


def test_other_dataset_starts_a_new_run(env):
    env.client()
    old = env.state.run["run_id"]
    env.state.add_results([[3, ["viejo"]]])
    env.state.wal.close()
    state = client_main.RunState(env.state_dir, "otro.parquet")
    assert state.run["run_id"] != old and state.received == 0


def test_missing_dataset_fails_instead_of_retrying(env):
    client = env.client()
    env.state.run["input_file"] = "no-existe.parquet"
    with pytest.raises(OSError):
        client.run()


def test_aborted_run_starts_over_with_a_new_id(env, monkeypatch):
    client = env.client()
    old = env.state.run["run_id"]
    # Subió todo y tenía un resultado cuando el gateway lo dio por perdido.
    env.state.run.update(batch_size=2, next_seq=BATCHES, uploaded=True)
    env.state.save()
    env.state.add_results([[3, ["viejo"]]])
    path = env.gateway.module._aborted_path(old)
    os.makedirs(os.path.dirname(path))
    open(path, "wb").close()

    client.run()
    assert os.listdir(env.gateway_state_dir) == [old]
    os.remove(path)
    os.rmdir(os.path.dirname(path))
    env.assert_exactly_once()

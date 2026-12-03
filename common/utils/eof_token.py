"""Propagación de EOF entre réplicas que comparten una cola de entrada.

El EOF de un cliente se trata como un *token* que circula por la MISMA cola de
datos hasta que todas las réplicas de la etapa lo vieron:

- Si la réplica no está en `eof.seen`, se anota y cuenta un EOF de upstream
  para ese cliente. Cuando juntó `upstream_amount` EOFs distintos, el cliente
  está terminado para esta réplica y se invoca `on_client_finished`.
- Si todavía faltan réplicas por verlo, se republica en la cola de entrada.
- Si ya lo vieron todas, se descarta.

Por qué no hay race condition: la cola se consume con `prefetch_count=1` y el
callback publica sus resultados ANTES de hacer ack. Entonces el broker no le
entrega el token a una réplica hasta que ésta terminó (y ackeó) el mensaje
anterior. Todo dato encolado antes del EOF se le entregó a su réplica antes
que el token, así que cuando una réplica ve el token ya procesó todo lo suyo.
El orden lo garantiza el broker sobre un único canal, no un timing entre
conexiones distintas (que era el origen del bug con el exchange de control).

IMPORTANTE: subir el prefetch o ackear antes de publicar rompe la garantía.
"""

from common.protocol.partial_results import EofResult
import os
import pickle
from common.persistence.atomic import atomic_write

STATE_DIR = os.getenv("STATE_DIR")

class EofTokenBarrier:
    def __init__(self, replica_id, replica_amount, upstream_amount, input_queue, state_dir=STATE_DIR):
        if replica_amount < 1:
            raise ValueError("replica_amount must be greater than zero")
        if upstream_amount < 1:
            raise ValueError("upstream_amount must be greater than zero")
        if not 0 <= replica_id < replica_amount:
            raise ValueError(
                f"replica_id must be in [0, {replica_amount}), got {replica_id}"
            )
        self.replica_id = replica_id
        self.replica_amount = replica_amount
        self.upstream_amount = upstream_amount
        self.input_queue = input_queue
        self.state_path = (
            os.path.join(state_dir, f"eof_barrier_{replica_id}.bin")
            if state_dir else None
        )
        state = self._load_state()
        self._pending = state.get("pending", {})
        self._finished = state.get("finished", {})

    def _load_state(self):
        if not self.state_path or not os.path.exists(self.state_path):
            return {}
        try:
            with open(self.state_path, "rb") as f:
                return pickle.load(f)
        except FileNotFoundError:
            return {}

    def _save_state(self):
        if not self.state_path:
            return
        os.makedirs(os.path.dirname(self.state_path), exist_ok=True)
        data = {"pending": self._pending, "finished": self._finished}
        if data["pending"] or data["finished"]:
            atomic_write(self.state_path, pickle.dumps(data))
        elif os.path.exists(self.state_path):
            os.remove(self.state_path)

    def on_token(self, eof: EofResult, on_client_finished):
        """Procesa un EOF recibido de la cola de entrada.

        Debe llamarse desde el callback de consumo, antes del ack.
        `on_client_finished(client_id)` debe flushear y emitir el EOF propio
        (con `seen` vacío) hacia la etapa siguiente.
        """
        first_sight = self.replica_id not in eof.seen
        if first_sight:
            eof.seen.add(self.replica_id)
        finished = eof.client in self._finished
        if first_sight and not finished:
            emitters = self._pending.setdefault(eof.client, set())
            if eof.emitter_id not in emitters:
                emitters.add(eof.emitter_id)
                self._save_state()
            if len(emitters) >= self.upstream_amount:
                # Emitir antes de olvidar: una caída en el medio repite el EOF (los
                # consumidores lo deduplican); al revés lo perdería.
                on_client_finished(eof.client)
                self._pending.pop(eof.client, None)
                self._finished[eof.client] = set()
                finished = True
                self._save_state()

        if len(eof.seen) >= self.replica_amount:
            if finished:
                completed = self._finished[eof.client]
                completed.add(eof.emitter_id)
                if len(completed) >= self.upstream_amount:
                    self._finished.pop(eof.client, None)
                self._save_state()
            return

        self.input_queue.send(eof.to_tlv())

    def on_abort(self, abort, on_client_aborted):
        """Un ClientAborted circula como el EOF: cada replica lo ve una vez, limpia
        su estado del cliente y la última en verlo invoca on_client_aborted, que debe
        reenviarlo a las salidas"""
        abort.seen.add(self.replica_id)
        self._pending.pop(abort.client, None)
        self._finished.pop(abort.client, None)
        self._save_state()
        if len(abort.seen) >= self.replica_amount:
            on_client_aborted(abort.client)
            return
        self.input_queue.send(abort.to_tlv())

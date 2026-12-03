import logging
import os

from common.protocol import partial_results

from .atomic import atomic_write
from .state_store import StateStore
from .utils import fsync_dir

FINISHED_FILE = "finished.bin"
EOF_RECORD_PREFIX = "eof/"


def eof_record_id(emitter_id: int) -> str:
    return f"{EOF_RECORD_PREFIX}{emitter_id}"


class StatefulNode:
    """Esqueleto de un nodo stateful con persistencia por cliente.

    Fija el orden de las operaciones (descartar -> aplicar -> persistir -> ack,
    y emitir -> finished.bin -> limpiar al terminar)."""

    STATE_CLASS = None
    KEEP_LOG = False
    LOG_TAG = "STATE"

    def __init__(self, state_dir):
        self.state_dir = state_dir
        self.pending = {}  # client_id -> mensajes desde el último checkpoint
        self.clients = {}  # client_id -> (StateStore, estado)
        self.finished = set()
        self._recover_clients()

    @property
    def upstream_amount(self):
        raise NotImplementedError

    @property
    def checkpoint_interval(self):
        raise NotImplementedError

    def _valid_item(self, item):
        raise NotImplementedError

    def _emit(self, client_id, store, state):
        raise NotImplementedError

    def _forward_abort(self, client_id):
        """Reenvía el abort a la etapa siguiente; por defecto es la última."""

    def _recover_clients(self):
        """Recorre state_dir antes de consumir.

        - Con finished.bin: el cliente ya emitió. Se recuerda como terminado
          (sus mensajes redelivered se descartan) y se borra el resto de su
          estado, por si se cayó entre el ack del último EOF y la limpieza.
        - Sin finished.bin: se recupera. Si ya tiene todos los EOF, se cayó
          entre loguear el último EOF y escribir finished.bin; ese EOF va a
          volver como duplicado y descartarse, así que hay que terminarlo acá.
        """
        if not os.path.isdir(self.state_dir):
            return
        for client_id in os.listdir(self.state_dir):
            client_dir = os.path.join(self.state_dir, client_id)
            if not os.path.isdir(client_dir):
                continue
            if os.path.exists(os.path.join(client_dir, FINISHED_FILE)):
                logging.info(
                    f"[{self.LOG_TAG}] Cliente {client_id} ya terminado, limpiando"
                )
                self.finished.add(client_id)
                self._cleanup_client(client_dir)
                continue
            _, state = self._client(client_id)
            logging.info(f"[{self.LOG_TAG}] Cliente {client_id} recuperado: {state}")
            if state.is_complete(self.upstream_amount):
                self._finish_client(client_id)

    @staticmethod
    def _cleanup_client(client_dir):
        """Borra todo el estado del cliente salvo finished.bin."""
        for name in os.listdir(client_dir):
            if name != FINISHED_FILE:
                os.remove(os.path.join(client_dir, name))
        fsync_dir(client_dir)

    def _finish_client(self, client_id):
        """Emite el resultado del cliente y lo cierra: emitir -> finished.bin ->
        borrar el resto. El ack del último EOF lo hace process_message después."""
        if client_id in self.finished or client_id not in self.clients:
            return

        store, state = self.clients[client_id]
        self._emit(client_id, store, state)
        self._close_client(client_id)

    def _abort_client(self, client_id):
        """Cierra al cliente sin emitir. Reenvía aunque ya esté terminado (otra
        réplica puede no estarlo) y deja finished.bin aunque no lo conozca, para
        descartar lo que llegue después."""
        self._forward_abort(client_id)
        self._close_client(client_id)
        logging.info(f"[{self.LOG_TAG}] Cliente {client_id} abortado")

    def _close_client(self, client_id):
        """Cierra al cliente: escribe finished.bin, borra el resto y lo saca de la memoria."""
        client_dir = os.path.join(self.state_dir, client_id)
        atomic_write(os.path.join(client_dir, FINISHED_FILE), b"")
        self.finished.add(client_id)
        if client_id in self.clients:
            store, _ = self.clients.pop(client_id)
            store.close()
        self._cleanup_client(client_dir)
        self.pending.pop(client_id, None)

    def _client(self, client_id):
        """Store y estado del cliente; la primera vez los recupera de disco
        (o arranca vacío si no hay nada)."""
        if client_id not in self.clients:
            store = StateStore(
                os.path.join(self.state_dir, client_id), keep_log=self.KEEP_LOG
            )
            self.clients[client_id] = (store, store.recover(self.STATE_CLASS()))
        return self.clients[client_id]

    def _record_id(self, result):
        """ID con el que se deduplica el mensaje en el log, o None si no se
        puede deduplicar (y entonces no se puede procesar de forma segura)."""
        if isinstance(result, partial_results.BatchResult):
            if result.batch_id is None or not all(
                self._valid_item(item) for item in result.results
            ):
                return None
            return result.batch_id
        if result.emitter_id < 0:
            return None
        return eof_record_id(result.emitter_id)

    def process_message(self, body, ack, nack):
        """Descartar (terminado / duplicado) -> aplicar -> persistir -> ack.

        Los mensajes inválidos se ackean y descartan: con nack volverían a la
        cola para siempre. Un error de disco en log() no se atrapa: el proceso
        muere sin ackear y el recovery reconstruye el estado desde disco.
        """
        try:
            result = partial_results.from_bytes(body)
        except (ValueError, KeyError) as e:
            logging.error(f"[{self.LOG_TAG}] Mensaje inválido, se descarta: {e}")
            ack()
            return

        if isinstance(result, partial_results.ClientAborted):
            self._abort_client(result.client)
            ack()
            return

        if not isinstance(
            result, (partial_results.BatchResult, partial_results.EofResult)
        ):
            logging.error(
                f"[{self.LOG_TAG}] Tipo inesperado {type(result).__name__}, se descarta"
            )
            ack()
            return

        if result.client in self.finished:
            ack()
            return

        record_id = self._record_id(result)
        if record_id is None:
            logging.error(
                f"[{self.LOG_TAG}] Mensaje sin ID deduplicable del cliente {result.client}, se descarta"
            )
            ack()
            return

        store, state = self._client(result.client)
        if store.is_processed(record_id):
            if (
                isinstance(result, partial_results.BatchResult)
                and result.emitter_id >= 0
            ):
                state.received.setdefault(result.emitter_id, set()).add(result.batch_id)
            ack()
            return

        state.apply(body)
        store.log(record_id, body)

        self.pending[result.client] = self.pending.get(result.client, 0) + 1
        if self.pending[result.client] >= self.checkpoint_interval:
            store.checkpoint(state)
            self.pending[result.client] = 0

        if state.is_complete(self.upstream_amount):
            self._finish_client(result.client)

        ack()

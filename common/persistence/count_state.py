import struct

from common.protocol import partial_results

from .wal import CorruptRecordError

HEADER = struct.Struct("!I")  # ids, cantidades y largos
WORD = struct.Struct("!QQQ")  # [ count, en, fr ] tras [ largo u32 ][ palabra utf-8 ]


class CountState:
    """Estado persistente de un cliente (PersistentState del StateStore).

    Suma de conteos por palabra, emisores de EOF vistos y, por emisor, los batches
    prometidos (expected) y los batch_id recibidos (received). No guarda el cliente:
    cada StateStore ya es de un solo cliente. Lo usan CountAggregation y Join.
    """

    def __init__(self, words=None, eof_emitters=(), expected=None, received=None):
        self.words = words if words is not None else {}  # palabra -> [count, en, fr]
        self.eof_emitters = set(eof_emitters)
        self.expected = expected or {}
        self.received = received or {}

    def apply(self, payload: bytes) -> None:
        """Aplica un mensaje crudo del log (BatchResult o EofResult en TLV)."""
        result = partial_results.from_bytes(payload)
        if isinstance(result, partial_results.EofResult):
            self.eof_emitters.add(result.emitter_id)
            if result.emitted is not None:
                self.expected[result.emitter_id] = result.emitted
            return
        if result.emitter_id >= 0 and result.batch_id is not None:
            self.received.setdefault(result.emitter_id, set()).add(result.batch_id)
        for item in result.results:
            total = self.words.setdefault(item.word, [0, 0, 0])
            total[0] += item.count
            total[1] += item.lang.get("en", 0)
            total[2] += item.lang.get("fr", 0)

    def is_complete(self, upstream_amount):
        """Devuelve True si se recibieron todos los EOF esperados y todos los batches de cada emisor."""
        if len(self.eof_emitters) < upstream_amount:
            return False
        return all(len(self.received.get(e, ())) >= n for e, n in self.expected.items())

    def __str__(self):
        return f"words={len(self.words)} eofs={sorted(self.eof_emitters)}"

    def to_bytes(self) -> bytes:
        """Serializa el estado a bytes para persistirlo en el WAL."""
        emitters = sorted(self.eof_emitters)
        parts = [HEADER.pack(len(emitters))]
        parts.extend(HEADER.pack(e) for e in emitters)
        parts.append(HEADER.pack(len(self.expected)))
        for e, n in self.expected.items():
            parts.append(HEADER.pack(e) + HEADER.pack(n))
        parts.append(HEADER.pack(len(self.received)))
        for e, ids in self.received.items():
            parts.append(HEADER.pack(e) + HEADER.pack(len(ids)))
            for id in ids:
                encoded = id.encode("utf-8")
                parts.append(HEADER.pack(len(encoded)) + encoded)
        parts.append(HEADER.pack(len(self.words)))
        for word, counts in self.words.items():
            encoded = word.encode("utf-8")
            parts.append(HEADER.pack(len(encoded)) + encoded + WORD.pack(*counts))
        return b"".join(parts)

    @staticmethod
    def from_bytes(data: bytes) -> "CountState":
        """Deserializa el estado desde bytes. Lanza CorruptRecordError si está truncado o corrupto."""
        pos = 0

        def take(fmt):
            nonlocal pos
            if pos + fmt.size > len(data):
                raise CorruptRecordError(f"count state truncated at {pos}")
            values = fmt.unpack_from(data, pos)
            pos += fmt.size
            return values

        emitters = [take(HEADER)[0] for _ in range(take(HEADER)[0])]
        expected = {}
        for _ in range(take(HEADER)[0]):
            e, n = take(HEADER)[0], take(HEADER)[0]
            expected[e] = n
        received = {}
        for _ in range(take(HEADER)[0]):
            e = take(HEADER)[0]
            ids = set()
            for _ in range(take(HEADER)[0]):
                (length,) = take(HEADER)
                if pos + length > len(data):
                    raise CorruptRecordError(f"count state id past end at {pos}")
                ids.add(data[pos : pos + length].decode("utf-8"))
                pos += length
            received[e] = ids
        words = {}
        for _ in range(take(HEADER)[0]):
            (length,) = take(HEADER)
            if pos + length > len(data):
                raise CorruptRecordError(f"count state word past end at {pos}")
            word = data[pos : pos + length].decode("utf-8")
            pos += length
            words[word] = list(take(WORD))
        if pos != len(data):
            raise CorruptRecordError(
                f"count state has {len(data) - pos} trailing bytes"
            )
        return CountState(words, emitters, expected, received)

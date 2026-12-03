# Módulos compartidos (`common`)

Este paquete reúne componentes reutilizados por el cliente, el gateway y los
workers del pipeline. No es un servicio independiente: sus módulos definen
protocolos de mensajes, acceso a RabbitMQ, persistencia y utilidades comunes.

## Dependencias

La dependencia declarada por este paquete es `pika`, usado por el middleware
RabbitMQ. Desde la raíz del repositorio se puede instalar con:

```bash
python -m pip install -r common/requirements.txt
```

Los servicios que usan `common` también instalan sus propias dependencias.

## Módulos

### `common.protocol`

- `internal_protocol.py`: serialización TLV binaria de tipos de resultado y
  campos para la comunicación interna del pipeline.
- `partial_results.py`: modelos de resultados parciales (`Article`,
  `CleanedWords`, `WordCount`, `Top20`, `EofResult`, entre otros), con métodos
  `to_tlv()` y `from_bytes()` para convertirlos desde y hacia bytes.
  `BatchResult` agrupa varios resultados del mismo cliente y `EofResult`
  señala el fin de los datos de un emisor.
- `external_protocol.py`: protocolo TCP entre el cliente y el gateway. Incluye
  mensajes de artículos y resultados, batches, ACKs, fin de registros,
  handshake y detección de ejecuciones abortadas.

Ejemplo de serialización interna:

```python
from common.protocol.partial_results import Before2020En, from_bytes

result = Before2020En("run-123", "https://example.com", "2020-06-11")
decoded = from_bytes(result.to_tlv())
```

`internal_protocol` y `partial_results` son para el formato interno del
pipeline; `external_protocol` se usa para la conexión TCP cliente-gateway. No
son formatos intercambiables.

### `common.middleware`

`middleware.py` define las interfaces y errores del middleware. La
implementación `middleware_rabbitmq.py` incluye:

- `MessageMiddlewareQueueRabbitMQ`, para publicar y consumir desde una cola
  durable.
- `MessageMiddlewareExchangeRabbitMQ`, para publicar y consumir mediante un
  exchange de tipo `topic`. Para consumir desde él, se configura una cola y sus
  routing keys al crear la instancia.

Ambas implementaciones aceptan un host RabbitMQ. El callback de
`start_consuming` recibe el cuerpo del mensaje y las funciones `ack` y `nack`.
El consumidor usa prefetch 1; el mensaje debe confirmarse (`ack`) una vez que
su procesamiento y persistencia terminaron. Ante un fallo recuperable puede
usarse `nack`, que solicita reencolar el mensaje.

```python
from common.middleware import MessageMiddlewareQueueRabbitMQ

queue = MessageMiddlewareQueueRabbitMQ("rabbitmq", "articles_queue")
try:
    queue.send(b"mensaje")
finally:
    queue.close()
```

Los errores de conexión y procesamiento se exponen mediante excepciones como
`MessageMiddlewareDisconnectedError` y `MessageMiddlewareMessageError`, que se
importan desde `common.middleware.middleware`.

### `common.persistence`

Proporciona persistencia local para recuperación tras reinicios:

- `WAL` registra mensajes en un log append-only con checksum, recuperación de
  registros incompletos y reproducción secuencial.
- `atomic_write` reemplaza un archivo de manera atómica y sincroniza los datos.
- `StateStore` combina un snapshot con un WAL y permite deduplicar mensajes por
  ID. `log()` debe completarse antes de confirmar el mensaje al broker.
- `StatefulNode` implementa el ciclo común de un worker con estado por cliente:
  deduplicación, recuperación, checkpoints y finalización.
- `CountState` es un estado persistente especializado para acumulaciones de
  conteos de palabras y seguimiento de emisores.

Los exports principales están disponibles así:

```python
from common.persistence import StateStore, WAL, atomic_write
```

El estado debe guardarse en un directorio persistente (por ejemplo, un volumen
Docker montado en `/state`) para que sobreviva al reemplazo del contenedor.

### `common.utils`

- `eof_token.py`: `EofTokenBarrier` propaga EOF y abortos entre réplicas que
  comparten una cola de entrada, y determina cuándo una etapa terminó de
  procesar un cliente.
- `heartbeat.py`: inicia y detiene un responder UDP `PONG`; el puerto se
  configura con `HEARTBEAT_PORT` (por defecto, `9500`).
- `logger.py`: `setup_logging()` configura el logging común con formato y
  niveles por severidad.

Para usar `EofTokenBarrier`, el callback debe invocar `on_token` o `on_abort`
antes de confirmar el mensaje. La barrera depende de que RabbitMQ preserve el
orden en la cola compartida: mantener `prefetch_count=1` y publicar antes del
`ack` es parte de esa garantía.

## Pruebas

Las pruebas unitarias de estos componentes están en `tests/unitary_tests/`.
Desde la raíz del repositorio se pueden ejecutar, por ejemplo, con:

```bash
python -m pytest tests/unitary_tests/test_external_protocol.py \
  tests/unitary_tests/test_batch_protocol.py \
  tests/unitary_tests/test_persistence.py \
  tests/unitary_tests/test_middleware_rabbitmq.py
```
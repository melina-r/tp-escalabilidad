# Count Aggregation

`CountAggregation` combina los conteos recibidos de las réplicas de
`word_counter` y publica una lista agregada por cliente hacia `join`.

## Flujo y reglas

- Entrada: exchange `AGGREGATION_PREFIX`, en la cola correspondiente a su ID.
- Acumula el total y los conteos por idioma (`en` y `fr`) de cada palabra.
- Persiste el estado y deduplica batches con `StatefulNode`.
- Cuando recibió el EOF y los `emitted` batches que promete, ordena las palabras, las divide en batches
  y las enruta a una réplica de `join` usando CRC32 del ID del cliente.
- Emite un EOF con la cantidad de batches publicados.

## Configuración

Los valores de Compose corresponden al compose principal, ubicado en la raíz.

| Variable | Default del código | Compose principal | Descripción |
| --- | --- | --- | --- |
| `ID` | `0` | `0`–`1` | Identificador único de esta réplica. |
| `MOM_HOST` | `localhost` | `rabbitmq` | Host del broker RabbitMQ. |
| `UPSTREAM_AMOUNT` | `0` | `1` | Emisores cuyos EOF debe recibir. Es `1` porque las réplicas de `word_counter` comparten `SHARED_EMITTER_ID`. |
| `AGGREGATION_PREFIX` | `count_aggregation` | `count_aggregation` | Exchange de entrada; también define la cola por réplica. |
| `COUNT_AGGREGATION_BATCH_SIZE` | `100` | `100` | Máximo de palabras por batch de salida; debe ser mayor que cero. |
| `OUTPUT_EXCHANGE` | `join` | `join` | Exchange donde publica los conteos agregados. |
| `JOIN_AMOUNT` | `1` | `2` | Número de réplicas de `join`, usado para seleccionar el destino. |
| `STATE_DIR` | `/state` | `/state` | Directorio del estado durable por cliente. |
| `CHECKPOINT_INTERVAL` | `100` | `100` | Mensajes procesados entre checkpoints. |
| `HEARTBEAT_PORT` | `9500` | `9500` | Puerto UDP del responder de heartbeat. |

`JOIN_AMOUNT` y los IDs deben corresponder a las réplicas realmente desplegadas.
`UPSTREAM_AMOUNT` no depende de la cantidad de réplicas de `word_counter`.

## Ejecución y pruebas

El worker se ejecuta como parte del stack principal:

```bash
docker compose up --build -d
docker compose logs -f count_aggregation_0
```

Desde la raíz, ejecutá su prueba unitaria con:

```bash
python -m pytest tests/unitary_tests/test_count_aggregation.py -v
```

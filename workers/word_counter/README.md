# Word Counter

`WordCounter` recibe abstracts ya limpiados y cuenta cada palabra como máximo
una vez por artículo. Distribuye los conteos por palabra entre las réplicas de
`count_aggregation`.

## Flujo y reglas

- Entrada: batches de `CleanedWords` desde `INPUT_QUEUE`.
- Para cada artículo, convierte sus palabras en un conjunto; las repeticiones
  dentro del mismo abstract no incrementan el conteo más de una vez.
- Cada palabra suma una aparición y se contabiliza también en el idioma del
  artículo (`en` o `fr`).
- La palabra se asigna a una réplica de agregación mediante CRC32 de su texto,
  por lo que todas sus apariciones llegan a la misma partición.
- Al completar los EOF de todos los cleaners, emite un EOF a cada destino de
  agregación.

## Configuración

Los valores de Compose corresponden al compose principal, ubicado en la raíz.

| Variable | Default del código | Compose principal | Descripción |
| --- | --- | --- | --- |
| `MOM_HOST` | `localhost` | `rabbitmq` | Host del broker RabbitMQ. |
| `INPUT_QUEUE` | `words_queue` | `words_queue` | Cola de `CleanedWords`. |
| `AGGREGATION_AMOUNT` | `2` | `2` | Número de réplicas de agregación de conteos. |
| `AGGREGATION_PREFIX` | `count_aggregation` | `count_aggregation` | Prefijo del exchange y las colas destino. |
| `WORD_COUNTER_BATCH_SIZE` | `100` | `100` | Se valida que sea mayor que cero; la salida se agrupa por batch recibido y partición, no se divide según este valor. |
| `WORD_CLEANER_AMOUNT` | `1` | `4` | Réplicas upstream cuyos EOF debe recibir la barrera. |
| `WORD_COUNTER_AMOUNT` | `1` | `2` | Cantidad de réplicas de este worker. |
| `ID` | `0` | `0`–`1` | Identificador único de esta réplica. |
| `STATE_DIR` | No definido | `/state` | Directorio para el estado durable de la barrera EOF. |
| `HEARTBEAT_PORT` | `9500` | `9500` | Puerto UDP del responder de heartbeat. |

La cantidad de `WORD_COUNTER_AMOUNT` debe coincidir con las réplicas activas y
sus IDs deben ser únicos. `AGGREGATION_AMOUNT` y `AGGREGATION_PREFIX` deben
coincidir con la configuración de `count_aggregation`.

## Ejecución y pruebas

El worker se ejecuta como parte del stack principal:

```bash
docker compose up --build -d
docker compose logs -f word_counter_0
```

Desde la raíz, ejecutá su prueba unitaria con:

```bash
python -m pytest tests/unitary_tests/test_word_counter.py -v
```

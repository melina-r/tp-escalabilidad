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
- Emite un batch a cada partición por cada batch de entrada, aunque quede
  vacío, y reenvía el EOF a todas sin coordinarse con las otras réplicas.

## Configuración

Los valores de Compose corresponden al compose principal, ubicado en la raíz.

| Variable | Default del código | Compose principal | Descripción |
| --- | --- | --- | --- |
| `MOM_HOST` | `localhost` | `rabbitmq` | Host del broker RabbitMQ. |
| `INPUT_QUEUE` | `words_queue` | `words_queue` | Cola de `CleanedWords`. |
| `AGGREGATION_AMOUNT` | `2` | `2` | Número de réplicas de agregación de conteos. |
| `AGGREGATION_PREFIX` | `count_aggregation` | `count_aggregation` | Prefijo del exchange y las colas destino. |
| `WORD_COUNTER_BATCH_SIZE` | `100` | `100` | Se valida que sea mayor que cero; la salida se agrupa por batch recibido y partición, no se divide según este valor. |
| `HEARTBEAT_PORT` | `9500` | `9500` | Puerto UDP del responder de heartbeat. |

`AGGREGATION_AMOUNT` y `AGGREGATION_PREFIX` deben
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

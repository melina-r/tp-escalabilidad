# Join

`Join` agrega por cliente los conteos que recibe de `count_aggregation` y
produce las consultas de palabras compartidas y top 20.

## Flujo y reglas

- Entrada: exchange `INPUT_EXCHANGE`, mediante la cola `join_{ID}`.
- Acumula los conteos totales y por idioma de cada palabra. El estado se
  persiste por cliente y deduplica batches.
- Una palabra es compartida si aparece al menos una vez en inglés y al menos
  una vez en francés.
- Selecciona las 20 palabras con mayor conteo total. En caso de empate, ordena
  alfabéticamente.
- Emite resultados y un EOF al gateway cuando recibió el EOF de cada partición de
  `count_aggregation` y los `emitted` batches que promete cada una.

## Configuración

Los valores de Compose corresponden al compose principal, ubicado en la raíz.

| Variable | Default del código | Compose principal | Descripción |
| --- | --- | --- | --- |
| `MOM_HOST` | `localhost` | `rabbitmq` | Host del broker RabbitMQ. |
| `INPUT_EXCHANGE` | `join_input` | `join` | Exchange de tipo topic de entrada. |
| `OUTPUT_QUEUE` | `join_output` | `results_queue` | Cola de resultados del gateway. |
| `UPSTREAM_AMOUNT` | `1` | `2` | Cantidad de emisores upstream cuyos EOF debe recibir. |
| `ID` | `0` | `0`–`1` | Identificador único; determina la routing key `join_{ID}`. |
| `STATE_DIR` | `/state` | `/state` (volumen montado) | Directorio del estado durable por cliente. |
| `CHECKPOINT_INTERVAL` | `100` | `100` (default del código) | Mensajes procesados entre checkpoints. |
| `HEARTBEAT_PORT` | `9500` | `9500` | Puerto UDP del responder de heartbeat. |

`UPSTREAM_AMOUNT` debe coincidir con las réplicas de `count_aggregation`; los
IDs de las réplicas de `join` deben ser únicos.

## Ejecución y pruebas

El worker se ejecuta como parte del stack principal:

```bash
docker compose up --build -d
docker compose logs -f join_0
```

Desde la raíz, ejecutá su prueba unitaria con:

```bash
python -m pytest tests/unitary_tests/test_join.py -v
```

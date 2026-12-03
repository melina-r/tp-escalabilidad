# Mean Aggregation

`MeanAggregation` calcula el promedio de palabras por artículo hasta 2020
inclusive y emite los artículos de 2021 en adelante cuyo conteo de palabras es
estrictamente mayor que ese promedio.

## Flujo y reglas

- Entrada: exchange `AGGREGATION_PREFIX`, en la cola de esta réplica.
- Recibe `ArticleWordCount` con URL, año y cantidad de palabras.
- Acumula suma y cantidad de artículos con año `<= 2020`.
- Cuando recibió el EOF y los `emitted` batches que promete, recorre los registros persistidos y emite
  los artículos con año `>= 2021` y conteo `> promedio histórico`.
- Si no hay artículos hasta 2020, el promedio no está definido: registra una
  advertencia y no emite artículos largos.
- Envía resultados en batches de tamaño `BATCH_SIZE` y un EOF final al gateway.

Este worker conserva el WAL (`KEEP_LOG`) porque necesita volver a leer los
artículos recientes al terminar. Mantener el volumen de `/state` es necesario
para poder recuperar la ejecución.

## Configuración

Los valores de Compose corresponden al compose principal, ubicado en la raíz.

| Variable | Default del código | Compose principal | Descripción |
| --- | --- | --- | --- |
| `ID` | `0` | `0`–`1` | Identificador único de esta réplica. |
| `MOM_HOST` | `localhost` | `rabbitmq` | Host del broker RabbitMQ. |
| `OUTPUT_QUEUE` | `mean_aggregation_queue` | `results_queue` | Cola de resultados para el gateway. |
| `UPSTREAM_AMOUNT` | `0` | `1` | Emisores cuyos EOF debe recibir. Es `1` porque las réplicas de `article_word_counter` comparten `SHARED_EMITTER_ID`. |
| `AGGREGATION_PREFIX` | `mean_aggregation` | `mean_aggregation` | Exchange de entrada y prefijo de la cola por réplica. |
| `BATCH_SIZE` | `100` | `100` (default del código) | Máximo de artículos por batch de salida. |
| `STATE_DIR` | `/state` | `/state` | Directorio del estado durable por cliente. |
| `CHECKPOINT_INTERVAL` | `100` | `100` (default del código) | Mensajes procesados entre checkpoints. |
| `HEARTBEAT_PORT` | `9500` | `9500` | Puerto UDP del responder de heartbeat. |

`UPSTREAM_AMOUNT` no depende de la cantidad de réplicas de
`article_word_counter`; `AGGREGATION_PREFIX` debe coincidir con su configuración
de salida.

## Ejecución y pruebas

El worker se ejecuta como parte del stack principal:

```bash
docker compose up --build -d
docker compose logs -f mean_aggregation_0
```

Desde la raíz, ejecutá su prueba unitaria con:

```bash
python -m pytest tests/unitary_tests/test_mean_aggregation.py -v
```

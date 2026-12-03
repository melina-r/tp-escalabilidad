# Article Word Counter

`ArticleWordCounter` calcula cuántas palabras distintas contiene cada artículo
limpio y enruta esos conteos por cliente a `mean_aggregation`.

## Flujo y reglas

- Entrada: batches de `CleanedWords` desde `INPUT_QUEUE`.
- Para cada artículo, cuenta `len(set(words))`; las palabras repetidas dentro
  del abstract cuentan una sola vez.
- Asigna todos los artículos de un cliente a la misma réplica de agregación
  usando CRC32 del ID del cliente.
- Emite `ArticleWordCount` con URL, cantidad de palabras y año. Al completar la
  barrera EOF, envía el EOF a la réplica asignada.

El EOF circula entre las réplicas del worker hasta que todas recibieron los EOF
de los cleaners upstream.

## Configuración

Los valores de Compose corresponden al compose principal, ubicado en la raíz.

| Variable | Default del código | Compose principal | Descripción |
| --- | --- | --- | --- |
| `MOM_HOST` | `localhost` | `rabbitmq` | Host del broker RabbitMQ. |
| `INPUT_QUEUE` | `article_words_queue` | `article_words_queue` | Cola de `CleanedWords`. |
| `AGGREGATION_AMOUNT` | `2` | `2` | Número de réplicas de `mean_aggregation`. |
| `AGGREGATION_PREFIX` | `mean_aggregation` | `mean_aggregation` | Prefijo del exchange y colas de agregación. |
| `WORD_CLEANER_AMOUNT` | `1` | `4` | Réplicas upstream cuyos EOF debe recibir la barrera. |
| `ARTICLE_WORD_COUNTER_AMOUNT` | `1` | `2` | Cantidad de réplicas de este worker. |
| `ID` | `0` | `0`–`1` | Identificador único de esta réplica. |
| `STATE_DIR` | No definido | `/state` | Directorio para el estado durable de la barrera EOF. |
| `HEARTBEAT_PORT` | `9500` | `9500` | Puerto UDP del responder de heartbeat. |

`AGGREGATION_AMOUNT` y `AGGREGATION_PREFIX` deben coincidir con
`mean_aggregation`; el número de réplicas y los IDs también deben ser
consistentes con `ARTICLE_WORD_COUNTER_AMOUNT`.

## Ejecución y pruebas

El worker se ejecuta como parte del stack principal:

```bash
docker compose up --build -d
docker compose logs -f article_word_counter_0
```

Desde la raíz, ejecutá su prueba unitaria con:

```bash
python -m pytest tests/unitary_tests/test_article_word_counter.py -v
```

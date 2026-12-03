# Article Word Counter

`ArticleWordCounter` calcula cuántas palabras distintas contiene cada artículo
limpio y enruta esos conteos por cliente a `mean_aggregation`.

## Flujo y reglas

- Entrada: batches de `CleanedWords` desde `INPUT_QUEUE`.
- Para cada artículo, cuenta `len(set(words))`; las palabras repetidas dentro
  del abstract cuentan una sola vez.
- Asigna todos los artículos de un cliente a la misma réplica de agregación
  usando CRC32 del ID del cliente.
- Emite `ArticleWordCount` con URL, cantidad de palabras y año.
- Por cada batch de entrada emite exactamente un batch a esa partición, aunque quede
  vacío: el receptor los cuenta para saber que no le falta ninguno.
- La réplica que toma el EOF lo reenvía a la partición del cliente con el mismo
  total de batches (`emitted`); no se espera a las otras réplicas porque el receptor cierra
  al cliente por conteo de batches, lleguen antes o después del EOF.
- `ClientAborted` se reenvía a la partición del cliente.

## Configuración

Los valores de Compose corresponden al compose principal, ubicado en la raíz.

| Variable | Default del código | Compose principal | Descripción |
| --- | --- | --- | --- |
| `MOM_HOST` | `localhost` | `rabbitmq` | Host del broker RabbitMQ. |
| `INPUT_QUEUE` | `article_words_queue` | `article_words_queue` | Cola de `CleanedWords`. |
| `AGGREGATION_AMOUNT` | `2` | `2` | Número de réplicas de `mean_aggregation`. |
| `AGGREGATION_PREFIX` | `mean_aggregation` | `mean_aggregation` | Prefijo del exchange y colas de agregación. |
| `HEARTBEAT_PORT` | `9500` | `9500` | Puerto UDP del responder de heartbeat. |

`AGGREGATION_AMOUNT` y `AGGREGATION_PREFIX` deben coincidir con
`mean_aggregation`. El worker no guarda estado ni necesita ID: todas las réplicas
se presentan con `SHARED_EMITTER_ID`. Si cambia su cantidad, sólo hay que
actualizar `MONITORED_NODES` del monitor.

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

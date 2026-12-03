# Year Filter

`YearFilter` recibe batches de artículos del gateway. Para la consulta 1,
emite la URL y fecha de modificación de los artículos en inglés modificados
hasta 2020 inclusive. También reenvía los artículos válidos a la etapa
`word_cleaner`.

## Flujo y reglas

- Entrada: `BatchResult` con artículos desde `INPUT_QUEUE`.
- Salida de resultados: `Before2020En` por `OUTPUT_QUEUE`.
- Salida hacia la siguiente etapa: artículos por `NEXT_STEP_QUEUE`.
- La fecha se obtiene del año inicial de `date_modified`. Si no se puede
  interpretar, el artículo se registra en el log y se descarta.
- Por cada batch de entrada emite exactamente un batch por salida, aunque quede
  vacío: el receptor los cuenta para saber que no le falta ninguno.
- La réplica que toma el EOF lo reenvía a ambas salidas con el mismo total de
  batches (`emitted`); no se espera a las otras réplicas porque el receptor cierra
  al cliente por conteo de batches, lleguen antes o después del EOF.
- `ClientAborted` se reenvía sólo a `word_cleaner`.

## Configuración

Los valores de Compose corresponden al compose principal, ubicado en la raíz.

| Variable | Default del código | Compose principal | Descripción |
| --- | --- | --- | --- |
| `MOM_HOST` | `localhost` | `rabbitmq` | Host del broker RabbitMQ. |
| `INPUT_QUEUE` | `year_filter_input` | `articles_queue` | Cola de artículos del gateway. |
| `OUTPUT_QUEUE` | `year_filter_output` | `results_queue` | Cola de resultados para el gateway. |
| `NEXT_STEP_QUEUE` | `next_step_queue` | `cleaner_input_queue` | Cola de artículos para `word_cleaner`. |
| `YEAR_FILTER_BATCH_SIZE` | `100` | `100` | Se valida que sea mayor que cero; no controla el tamaño del batch, que negocia el gateway con el cliente. |
| `HEARTBEAT_PORT` | `9500` | `9500` | Puerto UDP del responder de heartbeat. |

El worker no guarda estado ni necesita ID: todas las réplicas se presentan con
`SHARED_EMITTER_ID`. Cambiar su cantidad no requiere configurar otras etapas;
sólo hay que agregarlas a `MONITORED_NODES` del monitor.

## Ejecución y pruebas

El worker se ejecuta como parte del stack principal:

```bash
docker compose up --build -d
docker compose logs -f year_filter_0
```

Desde la raíz, ejecutá su prueba unitaria con:

```bash
python -m pytest tests/unitary_tests/test_year_filter.py -v
```

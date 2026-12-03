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
- El EOF circula entre las réplicas mediante `EofTokenBarrier`; una vez que
  todas procesaron el fin de entrada, cada réplica emite su EOF a ambas salidas.

## Configuración

Los valores de Compose corresponden al compose principal, ubicado en la raíz.

| Variable | Default del código | Compose principal | Descripción |
| --- | --- | --- | --- |
| `MOM_HOST` | `localhost` | `rabbitmq` | Host del broker RabbitMQ. |
| `INPUT_QUEUE` | `year_filter_input` | `articles_queue` | Cola de artículos del gateway. |
| `OUTPUT_QUEUE` | `year_filter_output` | `results_queue` | Cola de resultados para el gateway. |
| `NEXT_STEP_QUEUE` | `next_step_queue` | `cleaner_input_queue` | Cola de artículos para `word_cleaner`. |
| `YEAR_FILTER_AMOUNT` | `1` | `4` | Número de réplicas de esta etapa. |
| `UPSTREAM_AMOUNT` | `1` | No definido (`1`) | Número de emisores de EOF que espera la barrera. |
| `YEAR_FILTER_BATCH_SIZE` | `100` | `100` | Se valida que sea mayor que cero; no controla el tamaño del batch, que negocia el gateway con el cliente. |
| `YEAR_FILTER_ID` | `ID` o `0` | `0`–`3` | Identificador único de esta réplica. |
| `STATE_DIR` | No definido | `/state` | Ubicación del estado de la barrera EOF. |
| `HEARTBEAT_PORT` | `9500` | `9500` | Puerto UDP del responder de heartbeat. |

Al cambiar la cantidad de réplicas, actualizá `YEAR_FILTER_AMOUNT` y los IDs
para que sean únicos y estén dentro del rango `0` a `YEAR_FILTER_AMOUNT - 1`.
La configuración del gateway y las etapas siguientes también debe reflejar el
nuevo número de emisores.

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

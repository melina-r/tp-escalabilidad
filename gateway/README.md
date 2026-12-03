# Gateway

El gateway es el punto de entrada del pipeline: acepta conexiones TCP del
cliente, publica los artículos en RabbitMQ y devuelve los resultados de las
consultas. Mantiene una sesión independiente por cliente, por lo que puede
atender varias corridas concurrentes.

## Flujo

1. El cliente abre una sesión mediante el handshake del protocolo externo.
2. El gateway recibe batches de artículos, valida los campos requeridos y los
   publica como resultados parciales en la cola de entrada de RabbitMQ.
3. Un dispatcher consume los resultados de la cola de salida, los transforma
   al protocolo TCP del cliente y los guarda en el outbox durable de esa sesión.
4. Cuando llegan los EOF esperados y todos los batches, el gateway envía los
   resultados y marca el final de la sesión. El cliente confirma que los guardó
   y el gateway elimina el estado de esa ejecución.

El gateway convierte las salidas del pipeline en estas consultas:

| ID | Resultado |
| --- | --- |
| `1` | URL y fecha de modificación de artículos en inglés modificados hasta 2020 inclusive. |
| `3` | Palabras compartidas entre artículos en inglés y francés. |
| `4` | Top 20 de palabras por frecuencia. |
| `5` | Artículos posteriores a 2020 que superan el promedio de palabras de artículos hasta 2020 inclusive. |

Para cada artículo se requieren los campos `abstract`, `date_created`,
`date_modified`, `in_language`, `name` y `url`.

## Requisitos

- Docker y Docker Compose.
- RabbitMQ y los workers del pipeline. El compose principal del repositorio
  inicia estos servicios junto con el gateway.
- La red Docker `wikipedia_network`, creada por el compose principal.

## Ejecución

Desde la raíz del repositorio, construí e iniciá el stack:

```bash
docker compose up --build -d
```

El gateway escucha en el puerto `8080`, publicado también en el host para que
el cliente pueda conectarse. Para revisar su estado y logs:

```bash
docker compose ps gateway
docker compose logs -f gateway
```

Detené el stack desde la raíz con:

```bash
docker compose down
```

La imagen del gateway se construye desde la raíz del repositorio con
`gateway/Dockerfile`; su dependencia directa es `pika` (declarada en
`gateway/requirements.txt`).

## Variables de entorno

El compose principal configura los valores del stack. `MOM_HOST`, `INPUT_QUEUE`
y `OUTPUT_QUEUE` son obligatorios para iniciar el gateway; las demás variables
tienen los defaults indicados si no se definen.

| Variable | Valor predeterminado | Descripción |
| --- | --- | --- |
| `MOM_HOST` | Obligatoria; compose: `rabbitmq` | Hostname del broker RabbitMQ. |
| `INPUT_QUEUE` | Obligatoria; compose: `articles_queue` | Cola donde el gateway publica los artículos y mensajes de EOF. |
| `OUTPUT_QUEUE` | Obligatoria; compose: `results_queue` | Cola desde la que el gateway consume resultados del pipeline. |
| `SERVER_HOST` | `0.0.0.0` | Dirección local donde escucha el servidor TCP. |
| `SERVER_PORT` | `8080` | Puerto TCP del servidor. |
| `YEAR_FILTER_AMOUNT` | `1`; compose: `4` | Cantidad de réplicas de `year_filter`; se usa para calcular `QUERY_COUNT` si no se define. |
| `QUERY_COUNT` | `YEAR_FILTER_AMOUNT + 2` | Cantidad de mensajes EOF que el gateway espera antes de considerar completa una corrida. Ajustala si cambia la topología de etapas o réplicas. |
| `BATCH_SIZE` | `100` | Cantidad de artículos por batch negociada con el cliente durante el handshake. |
| `HANDSHAKE_TIMEOUT` | `5` segundos | Tiempo máximo para recibir el handshake inicial del cliente. |
| `WORKER_POOL_SIZE` | Cantidad de CPU disponible (o `4`) | Número de procesos del pool que procesan las solicitudes de carga de clientes. |
| `STATE_DIR` | `/state` | Directorio del outbox y estado por cliente. El compose lo monta en el volumen `state_gateway`. |
| `ABORT_GRACE` | `60` segundos | Tiempo que se concede a un cliente desconectado para reconectarse antes de abortar su corrida. |
| `HEARTBEAT_PORT` | `9500` | Puerto UDP donde responde el heartbeat utilizado por el monitor. |
| `PYTHONUNBUFFERED` | `1` en compose | Emite los logs de Python sin buffering. |

Los valores específicos del despliegue están en `environment` dentro de
`docker-compose.yaml`. Si se modifica el número de réplicas o las etapas del
pipeline, verificá que `QUERY_COUNT` coincida con los EOF que recibirá el
gateway.

## Reconexión y persistencia

El gateway guarda en `STATE_DIR` los resultados pendientes y los identificadores
necesarios para evitar procesar dos veces un batch. Si el cliente se desconecta,
puede reconectarse con el mismo ID durante `ABORT_GRACE`; el gateway reenvía
solo los resultados que el cliente todavía no confirmó. Si vence ese plazo, la
ejecución se aborta y una reconexión tardía recibe la notificación para comenzar
una nueva ejecución.

El volumen `state_gateway` permite recuperar el estado del gateway tras
reiniciar su contenedor. Para que una ejecución incompleta pueda continuar,
conservá también el estado del cliente, los workers y RabbitMQ: el estado del
gateway por sí solo no reconstruye mensajes que se hayan perdido del broker.
No elimines los volúmenes con `docker compose down -v` mientras quieras
reanudar una ejecución.

## Pruebas

Desde la raíz del repositorio, las pruebas unitarias más directamente
relacionadas con el gateway se ejecutan así:

```bash
python -m pytest tests/unitary_tests/test_gateway_batches.py \
  tests/unitary_tests/test_gateway_results.py -v
```

Las pruebas end-to-end requieren el stack levantado:

```bash
docker compose up --build -d
python -m pytest tests/e2e/test_concurrent_clients.py -v
```

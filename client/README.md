# Cliente

El cliente lee artículos desde un archivo Parquet, los envía al gateway del
pipeline y guarda los resultados de las consultas en archivos CSV. Se ejecuta
en Docker y se conecta a los servicios del compose principal del proyecto.

## Requisitos

- Docker y Docker Compose.
- El stack principal levantado desde la raíz del repositorio. Debe estar
  disponible la red externa `wikipedia_network` y el gateway en el puerto
  `8080`.
- Un archivo Parquet dentro de `datasets/` (el valor predeterminado es
  `wikipedia_articles_small.parquet`).

## Ejecución

Desde la raíz del repositorio, primero construí e iniciá el pipeline:

```bash
docker compose up --build -d
```

Luego iniciá el cliente:

```bash
docker compose -f client/docker-compose.yaml up --build -d
```

Para ver el avance y posibles errores:

```bash
docker logs -f client_1
```

El cliente procesa el dataset hasta recibir los resultados y escribir los CSV
en `output/` en la raíz del repositorio. Para detener únicamente el cliente:

```bash
docker compose -f client/docker-compose.yaml down
```

Para detener también el pipeline, desde la raíz:

```bash
docker compose down
```

## Elegir otro dataset

El compose del cliente monta `datasets/` como solo lectura y usa por defecto
`wikipedia_articles_small.parquet`. Para seleccionar otro archivo, definí
`DATASET_FILE` antes de iniciar el compose. Por ejemplo, en PowerShell:

```powershell
$env:DATASET_FILE = "wikipedia_articles_medium.parquet"
docker compose -f client/docker-compose.yaml up --build -d
```

O en Bash:

```bash
DATASET_FILE=wikipedia_articles_medium.parquet \
  docker compose -f client/docker-compose.yaml up --build -d
```

El nombre debe corresponder a un archivo disponible en `datasets/`.

## Variables de entorno

El cliente lee su configuración del entorno. El compose define algunos valores
directamente y permite elegir el dataset y el directorio de salida mediante
variables de Compose:

| Variable | Valor predeterminado | Descripción |
| --- | --- | --- |
| `DATASET_FILE` | `wikipedia_articles_small.parquet` | Nombre del archivo dentro de `datasets/`. Compose lo usa para construir `INPUT_FILE`. |
| `INPUT_FILE` | `/app/datasets/wikipedia_articles_small.parquet` | Ruta del archivo Parquet dentro del contenedor. También puede apuntar a un directorio con archivos Parquet si se configura directamente. |
| `OUTPUT_DIR` | `/output` | Directorio dentro del contenedor donde se escriben los CSV. El compose monta `output/` del repositorio en `/output`; para que los resultados queden en el host, mantené este valor o ajustá también el volumen. |
| `STATE_DIR` | `/state` | Directorio del estado durable usado para reanudar la corrida. En el compose está montado al volumen `state_client_1`. |
| `SERVER_HOST` | `gateway` | Nombre o dirección del gateway al que se conecta el cliente. |
| `SERVER_PORT` | `8080` | Puerto TCP del gateway. |
| `CONNECT_TIMEOUT` | `10` segundos | Tiempo máximo para establecer una conexión con el gateway. |
| `RECONNECT_DELAY` | `1` segundo | Espera entre intentos de reconexión cuando se pierde la conexión. |
| `RESULT_LOG_EVERY` | `100` filas | Cantidad de filas recibidas entre mensajes de progreso en el log. |
| `SEQ_SAVE_EVERY` | `50` batches | Cada cuántos batches enviados se guarda el avance de carga en disco. |
| `PYTHONUNBUFFERED` | `1` en Compose | Hace que los logs de Python se emitan sin esperar a que se llene el buffer. |

En el compose actual, `SERVER_HOST`, `SERVER_PORT`, `INPUT_FILE` y `STATE_DIR`
se configuran en `client/docker-compose.yaml`. `DATASET_FILE` y `OUTPUT_DIR`
se interpolan desde el entorno o desde un archivo `.env` de Compose. Las otras
variables que usa el programa se pueden agregar o cambiar en la sección
`environment` de ese compose.

## Archivos de salida

Los cuatro CSV se escriben en el directorio `output/` del repositorio:

| Archivo | Contenido |
| --- | --- |
| `urls_before_2020_en.csv` | URL y fecha de modificación de artículos en inglés modificados hasta 2020 inclusive (`url`, `date_modified`). |
| `shared_words.csv` | Palabras presentes en artículos tanto en inglés como en francés (`word`). |
| `top_words.csv` | Las 20 palabras más frecuentes en los abstracts (`word`, `count`). |
| `long_articles.csv` | URL y cantidad de palabras de artículos posteriores a 2020 que superan el promedio de palabras de los artículos hasta 2020 inclusive (`url`, `word_count`). |

Si ya existían, los archivos se regeneran al completar una ejecución.

## Reanudación y estado

El cliente guarda su avance y los resultados recibidos en el volumen Docker
`state_client_1`. Si se interrumpe o se cae, al volver a iniciar el contenedor
con el mismo volumen retoma la ejecución y reconecta al gateway:

```bash
docker start client_1
```

No elimines el volumen del cliente (`docker compose down -v`) si necesitás
reanudar una corrida. Si el gateway aborta la ejecución, el cliente la inicia
nuevamente desde el dataset. El estado del cliente es independiente del estado
del pipeline; ante pérdida del estado o de los mensajes del broker puede ser
necesario reiniciar la ejecución completa.

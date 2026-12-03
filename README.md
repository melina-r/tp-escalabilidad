# TP‑Escalabilidad
Trabajo práctico de escalabilidad para la materia Sistemas Distribuidos I - Grupo 19

Simula un pipeline de procesamiento de artículos donde varios workers filtran, transforman y agregan datos antes de enviarlos al cliente.

## Arquitectura y flujo de datos
```mermaid
flowchart TD
    Cliente -->|ARTICLE| Gateway
    Gateway -->|ARTICLE| YearFilter
    YearFilter -->|Before2020En| Gateway
    YearFilter -->|Article| WordCleaner
    Gateway -->|Before2020En| Cliente
    WordCleaner -->|CleanedWords| WordCounter
    WordCleaner -->|CleanedWords| ArticleWordCounter
    WordCounter -->|WordCount| CountAggregation
    CountAggregation -->|WordCount| Join
    Join -->|Top20| Gateway
    Join -->|SharedWords| Gateway
    Gateway -->|Top20| Cliente
    Gateway -->|SharedWords| Cliente
    ArticleWordCounter -->|ArticleWords| MeanAggregation
    MeanAggregation -->|LongArticle| Gateway
    Gateway -->|LongArticle| Cliente
```

## Dependencias
- **Python 3.9+** (se usa `requirements.txt` dentro de cada worker)
- **Docker & Docker‑Compose** (para levantar todo el stack)
- **RabbitMQ** (broker de mensajería, incluido en el compose)
- **NLTK** (stop‑words en `WordCleaner`)

## Cómo ejecutar el proyecto
```bash
#Construir y levantar los contenedores
docker compose up --build -d   # -d para ejecutar en background

#Construir y levantar el cliente
cd client
docker compose up --build -d
```

El cliente y el gateway guardan su estado en volúmenes. Si el cliente se cae,
`docker start client_1` retoma la corrida. Si se elimina RabbitMQ con una corrida
a medias, sus mensajes se pierden y no se puede retomar: hay que borrar los
volúmenes de ambos compose con `docker compose down -v`.

## Como ejecutar los tests

```bash
#Construir y levantar los contenedores
docker compose up --build -d   # -d para ejecutar en background
python -m pytest tests -v       # -v para ver los detalles
docker compose down
```

## Generar referencias y verificar un dataset

Generá primero los CSV de referencia a partir del dataset. Los archivos se
guardan localmente en `verify/expected_outputs/<nombre_del_dataset>/` y están
excluidos de Git para no subir resultados grandes.

```bash
python verify/generate_expected_outputs.py datasets/wikipedia_articles_small.csv
```

Después, construí y levantá los servicios, ejecutá el cliente con ese dataset y
compará sus cuatro salidas con las referencias. El orden de las filas no afecta
la comparación.

```bash
python verify/run_dataset.py wikipedia_articles_small.csv
```

El argumento del generador puede ser cualquier archivo CSV con las columnas
`abstract`, `date_modified`, `in_language` y `url`; por ejemplo:
`python verify/generate_expected_outputs.py datasets/wikipedia_articles_big.csv`.
También se puede elegir otro directorio de salida con `--output-dir`.
Para contar palabras se usa la limpieza del worker: minúsculas, stopwords en
inglés y francés, exclusión de números y palabras únicas por abstract. El año
se obtiene de `date_modified`, como en el pipeline. Para ejecutar el generador
fuera de Docker, instalá sus dependencias y el corpus de stopwords de NLTK:

```bash
python -m pip install -r workers/requirements.txt
python -m nltk.downloader stopwords
```

El stack principal queda levantado al terminar la verificación.

## Batches entre workers

Estos enlaces publican resultados de datos agrupados en un único mensaje de
RabbitMQ: `YearFilter -> Gateway`, `WordCounter -> CountAggregation`,
`CountAggregation -> Join`, `ArticleWordCounter -> MeanAggregation` y
`YearFilter -> WordCleaner -> {WordCounter, ArticleWordCounter}`.

Las etapas stateless emiten un batch por cada batch del gateway (y por cada
destino), aunque quede vacío, así que su tamaño es el que el gateway negocia con
el cliente (`BATCH_SIZE`, default `100`). `COUNT_AGGREGATION_BATCH_SIZE`, también
con default `100`, define el de `CountAggregation -> Join`; debe ser mayor que
cero y se puede definir en un archivo `.env` junto a `docker-compose.yaml`:

```dotenv
COUNT_AGGREGATION_BATCH_SIZE=100
```

El EOF es un mensaje individual que lleva la cantidad de batches emitidos. Cada
receptor cierra al cliente cuando juntó esa cantidad, sin que las réplicas tengan
que coordinarse (ver [common](common/README.md)).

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

## Como ejecutar los tests

```bash
#Construir y levantar los contenedores
docker compose up --build -d   # -d para ejecutar en background
python -m pytest tests -v       # -v para ver los detalles
docker compose down
```

## Escalar YearFilter y WordCleaner

La cantidad de réplicas se configura de forma independiente mediante
`YEAR_FILTER_REPLICAS` y `WORD_CLEANER_REPLICAS` (ambas valen `1` por defecto).
Por ejemplo, crear o editar el archivo `.env` junto a `docker-compose.yaml`:

```dotenv
YEAR_FILTER_REPLICAS=3
WORD_CLEANER_REPLICAS=2
```

```bash
docker compose up --build -d
```

El gateway distribuye un EOF por cada réplica de `YearFilter` y espera sus
resultados antes de cerrar la respuesta del cliente. Las réplicas de ambos
workers coordinan la finalización por cliente mediante exchanges de control;
una única réplica de `WordCleaner` propaga el EOF final por cada cola downstream.
Los valores configurados deben coincidir con las réplicas iniciadas; si alguna
falta, la barrera de EOF no se completa.

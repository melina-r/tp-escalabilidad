# Word Cleaner

`WordCleaner` procesa los artículos que entrega `year_filter` y distribuye
resultados limpios a dos ramas: el conteo global de palabras y el conteo de
palabras por artículo.

## Flujo y reglas

- Entrada: batches de `Article` desde `INPUT_QUEUE`.
- Acepta artículos en inglés (`en`) o francés (`fr`) con abstract no vacío;
  obtiene el año desde `date_modified`.
- Convierte el abstract a minúsculas, extrae tokens alfanuméricos, excluye
  stopwords en inglés y francés y elimina tokens que son números.
- Publica los mismos `CleanedWords` en `OUTPUT_WORDS_QUEUE` y
  `OUTPUT_ARTICLES_QUEUE`.
- Emite un batch por cada batch de entrada, aunque quede vacío, y reenvía el
  EOF a ambas ramas sin coordinarse con las otras réplicas.

El contenedor del worker instala NLTK y descarga el corpus `stopwords` durante
la construcción de la imagen.

## Configuración

Los valores de Compose corresponden al compose principal, ubicado en la raíz.

| Variable | Default del código | Compose principal | Descripción |
| --- | --- | --- | --- |
| `MOM_HOST` | `localhost` | `rabbitmq` | Host del broker RabbitMQ. |
| `INPUT_QUEUE` | `cleaner_input_queue` | `cleaner_input_queue` | Cola de artículos recibidos desde `year_filter`. |
| `OUTPUT_WORDS_QUEUE` | `words_queue` | `words_queue` | Salida hacia `word_counter`. |
| `OUTPUT_ARTICLES_QUEUE` | `articles_queue` | `article_words_queue` | Salida hacia `article_word_counter`. |
| `HEARTBEAT_PORT` | `9500` | `9500` | Puerto UDP del responder de heartbeat. |

## Ejecución y pruebas

El worker se ejecuta como parte del stack principal:

```bash
docker compose up --build -d
docker compose logs -f word_cleaner_0
```

Desde la raíz, ejecutá su prueba unitaria con:

```bash
python -m pytest tests/unitary_tests/test_word_cleaner.py -v
```

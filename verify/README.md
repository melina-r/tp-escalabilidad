# Generación de resultados de verificación

El archivo `generate_output.py` genera los resultados esperados para verificar
el procesamiento del dataset de artículos de Wikipedia. Lee un archivo CSV,
ejecuta las consultas sobre fechas, idiomas y palabras de los abstracts, y
guarda los resultados en archivos JSON.

## Requisitos

Instalar las dependencias necesarias:

```powershell
pip install pandas nltk
```

El script utiliza las stopwords de inglés y francés de NLTK. Si todavía no
están descargadas, hacerlo una vez desde Python:

```powershell
python -c "import nltk; nltk.download('stopwords')"
```

## Uso

Ejecutar desde la raíz del proyecto:

```powershell
python verify\generate_output.py [dataset] [output_dir]
```

### Argumentos

- `dataset`: ruta al archivo CSV de entrada.
  - Valor por defecto: `datasets/wikipedia_articles_small.csv`
- `output_dir`: carpeta donde se guardan los resultados.
  - Valor por defecto: `output/`

La carpeta de salida y sus carpetas padre se crean automáticamente si no
existen.

### Ejemplos

Usar los valores por defecto:

```powershell
python verify\generate_output.py
```

Especificar solamente el dataset:

```powershell
python verify\generate_output.py datasets\input.csv
```

Especificar el dataset y la carpeta de salida:

```powershell
python verify\generate_output.py datasets\input.csv output\large
```

También se puede consultar la ayuda:

```powershell
python verify\generate_output.py --help
```

## Archivos generados

El script genera los siguientes archivos JSON dentro de `output_dir`:

- `urls_before_2020_en.json`: URLs y fechas de modificación de artículos en
  inglés modificados hasta 2020 inclusive.
- `shared_words.json`: palabras únicas compartidas entre abstracts en inglés y
  francés, excluyendo stopwords y números.
- `top_words.json`: las 20 palabras más utilizadas en los abstracts,
  contabilizadas como máximo una vez por abstract y excluyendo stopwords y
  números.
- `long_articles.json`: URLs de artículos modificados después de 2020 cuyo
  abstract supera el promedio de palabras de los abstracts hasta 2020
  inclusive, junto con su cantidad de palabras.

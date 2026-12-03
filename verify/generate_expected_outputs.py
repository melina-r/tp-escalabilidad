import argparse
import csv
import re
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_OUTPUT_ROOT = ROOT / "verify" / "expected_outputs"
REQUIRED_COLUMNS = {"abstract", "date_modified", "in_language", "url"}
OUTPUT_HEADERS = {
    "urls_before_2020_en.csv": ["url", "date_modified"],
    "shared_words.csv": ["word"],
    "top_words.csv": ["word", "count"],
    "long_articles.csv": ["url", "word_count"],
}
WORD_REGEX = re.compile(r"\b\w+\b")
NUMBER_REGEX = re.compile(r"[+-]?((\d+\.?\d*)|(\.\d+))")


def get_stop_words():
    try:
        from nltk.corpus import stopwords

        return set(stopwords.words("english")) | set(stopwords.words("french"))
    except ImportError as error:
        raise RuntimeError(
            "Falta NLTK. Instalá las dependencias con "
            "'python -m pip install -r workers/requirements.txt'."
        ) from error
    except LookupError as error:
        raise RuntimeError(
            "No se encontró el corpus stopwords de NLTK. Ejecutá "
            "'python -m nltk.downloader stopwords' y volvé a intentar."
        ) from error


def extract_non_stopwords(abstract, stop_words):
    words = WORD_REGEX.findall(abstract.lower())
    return [
        word
        for word in words
        if word not in stop_words and not NUMBER_REGEX.fullmatch(word)
    ]


def parse_year(date_modified):
    try:
        return int(date_modified.split("-", 1)[0])
    except (AttributeError, ValueError):
        return None


def _parse_language(value):
    if isinstance(value, dict):
        return value.get("identifier") or ""
    return "" if value is None else str(value)


GENERATOR_COLUMNS = ["abstract", "date_modified", "in_language", "url"]


def _iter_parquet_rows(path):
    import pyarrow.parquet as pq

    for record_batch in pq.ParquetFile(path).iter_batches(columns=GENERATOR_COLUMNS):
        for row in record_batch.to_pylist():
            yield {
                "abstract": "" if row.get("abstract") is None else str(row["abstract"]),
                "date_modified": ""
                if row.get("date_modified") is None
                else str(row["date_modified"]),
                "in_language": _parse_language(row.get("in_language")),
                "url": "" if row.get("url") is None else str(row["url"]),
            }


def iter_dataset_rows(input_path):
    input_path = Path(input_path)
    if input_path.is_dir():
        paths = sorted(input_path.glob("*.parquet"))
        for i, path in enumerate(paths, 1):
            print(f"[{i}/{len(paths)}] Leyendo {path.name}...", flush=True)
            yield from _iter_parquet_rows(path)
    elif input_path.suffix == ".parquet":
        yield from _iter_parquet_rows(input_path)
    else:
        with input_path.open(encoding="utf-8-sig", newline="") as csv_file:
            reader = csv.DictReader(csv_file)
            missing = REQUIRED_COLUMNS - set(reader.fieldnames or [])
            if missing:
                raise ValueError(
                    f"{input_path} no contiene las columnas requeridas: "
                    f"{', '.join(sorted(missing))}"
                )
            yield from reader


def write_csv(path, header, rows):
    with path.open("w", encoding="utf-8", newline="") as csv_file:
        writer = csv.writer(csv_file)
        writer.writerow(header)
        writer.writerows(rows)


def generate_expected_outputs(input_path, output_dir=None):
    input_path = Path(input_path)
    output_dir = (
        Path(output_dir)
        if output_dir is not None
        else DEFAULT_OUTPUT_ROOT / input_path.stem
    )
    stop_words = get_stop_words()
    word_counts = Counter()
    words_by_language = {"en": set(), "fr": set()}
    historical_rows = []
    historical_word_total = 0
    historical_article_count = 0
    recent_articles = []

    for row in iter_dataset_rows(input_path):
        language = row["in_language"]
        year = parse_year(row["date_modified"])
        if year is None:
            continue

        if language == "en" and year <= 2020:
            historical_rows.append((row["url"], row["date_modified"]))

        abstract = row["abstract"] or ""
        if language not in words_by_language or not abstract:
            continue

        words = set(extract_non_stopwords(abstract, stop_words))
        word_counts.update(words)
        words_by_language[language].update(words)

        if year <= 2020:
            historical_word_total += len(words)
            historical_article_count += 1
        else:
            recent_articles.append((row["url"], len(words)))

    shared_words = sorted(words_by_language["en"] & words_by_language["fr"])
    top_words = sorted(word_counts.items(), key=lambda item: (-item[1], item[0]))[:20]
    if historical_article_count:
        historical_average = historical_word_total / historical_article_count
        long_articles = [
            (url, count) for url, count in recent_articles if count > historical_average
        ]
    else:
        historical_average = None
        long_articles = []

    output_dir.mkdir(parents=True, exist_ok=True)
    write_csv(
        output_dir / "urls_before_2020_en.csv",
        OUTPUT_HEADERS["urls_before_2020_en.csv"],
        sorted(historical_rows),
    )
    write_csv(
        output_dir / "shared_words.csv",
        OUTPUT_HEADERS["shared_words.csv"],
        ((word,) for word in shared_words),
    )
    write_csv(
        output_dir / "top_words.csv",
        OUTPUT_HEADERS["top_words.csv"],
        top_words,
    )
    write_csv(
        output_dir / "long_articles.csv",
        OUTPUT_HEADERS["long_articles.csv"],
        sorted(long_articles),
    )

    return {
        "output_dir": output_dir,
        "historical_articles": len(historical_rows),
        "shared_words": len(shared_words),
        "top_words": len(top_words),
        "long_articles": len(long_articles),
        "historical_average": historical_average,
    }


def main():
    parser = argparse.ArgumentParser(
        description=(
            "Genera los CSV esperados para las consultas del pipeline "
            "a partir de un dataset de artículos."
        )
    )
    parser.add_argument("input_csv", type=Path, help="CSV de artículos a analizar.")
    parser.add_argument(
        "--output-dir",
        type=Path,
        help=(
            "Directorio destino de los cuatro CSV. Por defecto: "
            "verify/expected_outputs/<nombre_del_dataset>/."
        ),
    )
    args = parser.parse_args()

    try:
        result = generate_expected_outputs(args.input_csv, args.output_dir)
    except (OSError, RuntimeError, ValueError) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1

    print(f"Referencias generadas en {result['output_dir']}")
    print(
        "Filas: "
        f"históricos={result['historical_articles']}, "
        f"compartidas={result['shared_words']}, "
        f"top20={result['top_words']}, "
        f"extensos={result['long_articles']}"
    )
    if result["historical_average"] is None:
        print(
            "No hay abstracts históricos válidos; no se generaron artículos extensos."
        )
    else:
        print(
            f"Promedio histórico de palabras únicas: {result['historical_average']:.6f}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

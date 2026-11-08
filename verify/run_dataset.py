import argparse
import csv
import os
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path
import time

ROOT = Path(__file__).resolve().parents[1]
DATASETS_DIR = ROOT / "datasets"
OUTPUT_DIR = ROOT / "output"
EXPECTED_OUTPUT_DIR = ROOT / "verify" / "expected_outputs"
OUTPUT_FILES = {
    "urls_before_2020_en.csv": ["url", "date_modified"],
    "shared_words.csv": ["word"],
    "top_words.csv": ["word", "count"],
    "long_articles.csv": ["url", "word_count"],
}


def read_csv(path):
    with path.open(encoding="utf-8-sig", newline="") as csv_file:
        return list(csv.reader(csv_file))


def compare_outputs(dataset, actual_dir):
    expected_dir = EXPECTED_OUTPUT_DIR / dataset.stem
    errors = []

    for filename, expected_header in OUTPUT_FILES.items():
        expected_path = expected_dir / filename
        actual_path = actual_dir / filename
        if not expected_path.is_file():
            errors.append(f"Falta el archivo esperado: {expected_path}")
            continue
        if not actual_path.is_file():
            errors.append(f"El cliente no generó el archivo: {actual_path}")
            continue

        expected_rows = read_csv(expected_path)
        actual_rows = read_csv(actual_path)
        if not expected_rows or expected_rows[0] != expected_header:
            errors.append(
                f"{expected_path}: encabezado esperado {expected_header}, "
                f"obtenido {expected_rows[0] if expected_rows else 'vacío'}"
            )
            continue
        if not actual_rows or actual_rows[0] != expected_header:
            errors.append(
                f"{actual_path}: encabezado esperado {expected_header}, "
                f"obtenido {actual_rows[0] if actual_rows else 'vacío'}"
            )
            continue

        expected_counts = Counter(map(tuple, expected_rows[1:]))
        actual_counts = Counter(map(tuple, actual_rows[1:]))
        if expected_counts != actual_counts:
            missing = list((expected_counts - actual_counts).items())[:3]
            unexpected = list((actual_counts - expected_counts).items())[:3]
            errors.append(
                f"{filename}: faltan filas {missing}; filas inesperadas {unexpected}"
            )
        else:
            print(f"OK {filename}: {len(actual_rows) - 1} filas")

    return errors


def run_compose(command, *, env=None):
    subprocess.run(command, cwd=ROOT, env=env, check=True)


def main():
    dataset_names = sorted(
        path.name
        for path in DATASETS_DIR.iterdir()
        if path.is_dir() or path.suffix in (".csv", ".parquet")
    )
    parser = argparse.ArgumentParser(
        description="Ejecuta el pipeline para un dataset y verifica sus CSV de salida."
    )
    parser.add_argument(
        "dataset",
        choices=dataset_names,
        help="Nombre del CSV dentro de datasets/.",
    )
    args = parser.parse_args()
    dataset = DATASETS_DIR / args.dataset
    expected_dir = EXPECTED_OUTPUT_DIR / dataset.stem
    if not expected_dir.is_dir():
        print(
            f"No existen referencias para {dataset.name}. Generalas primero con:\n"
            f"python verify/generate_expected_outputs.py datasets/{dataset.name}",
            file=sys.stderr,
        )
        return 1

    OUTPUT_DIR.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(
        prefix=f".{dataset.stem}-run-", dir=OUTPUT_DIR
    ) as temp_output:
        temp_output_path = Path(temp_output)
        container_output_dir = f"/output/{temp_output_path.name}"
        client_env = os.environ.copy()
        client_env["DATASET_FILE"] = dataset.name
        client_env["OUTPUT_DIR"] = container_output_dir

        print("Levantando el stack con Docker Compose...")
        run_compose(["docker", "compose", "up", "--build", "--detach"])

        print(f"Ejecutando el cliente con {dataset.name}...")
        client_compose = [
            "docker",
            "compose",
            "-f",
            "client/docker-compose.yaml",
        ]
        print(f"Ejecutando el cliente con {dataset.name}...")
        start = time.monotonic()
        run_compose(
            client_compose
            + [
                "up",
                "--build",
                "--abort-on-container-exit",
                "--exit-code-from",
                "client_1",
            ],
            env=client_env,
        )
        end = time.monotonic()
        print(f"Tiempo de ejecución: {end - start:.2f} segundos")

        errors = compare_outputs(dataset, temp_output_path)
        if errors:
            print("La verificación falló:", file=sys.stderr)
            for error in errors:
                print(f"- {error}", file=sys.stderr)
            return 1

    print(f"Todas las salidas coinciden con verify/expected_outputs/{dataset.stem}/.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

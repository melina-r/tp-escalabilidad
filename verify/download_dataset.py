"""Descarga los parquets del dataset de Kaggle a datasets/.

Corre una sola vez en el host:

    .venv/bin/python verify/download_dataset.py

Requiere `kagglehub` (pip install kagglehub) y credenciales de Kaggle
(~/.kaggle/kaggle.json o KAGGLE_USERNAME/KAGGLE_KEY).
"""

import shutil
from pathlib import Path

import kagglehub

ROOT = Path(__file__).resolve().parents[1]
DATASETS_DIR = ROOT / "datasets"

DATASET = "wikimedia-foundation/wikipedia-structured-contents"

# Archivos a descargar dentro del dataset. Completar con la lista deseada.
FILES = [
    "enwiki/data/enwiki_namespace_0_00000.parquet",
    "frwiki/data/frwiki_namespace_0_00000.parquet",
]


def main():
    DATASETS_DIR.mkdir(exist_ok=True)
    for remote_path in FILES:
        local_path = Path(
            kagglehub.dataset_download(DATASET, path=remote_path)
        )
        dest = DATASETS_DIR / local_path.name
        shutil.copy(local_path, dest)
        print(f"Descargado {remote_path} -> {dest}")


if __name__ == "__main__":
    main()

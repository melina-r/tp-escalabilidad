"""Descarga el dataset completo de Kaggle y arma los directorios datasets/.

Corre en el host:

    .venv/bin/python verify/download_dataset.py

- Descarga el dataset al cache de kagglehub (subsecuentes corridas no re-descargan).
- Arma datasets/full/ con hardlinks a TODOS los parquets.
- Arma datasets/half/ con hardlinks a la mitad (1 de cada 2, ordenado).
- Arma datasets/quarter/ con hardlinks a un cuarto (1 de cada 4, ordenado).

Requiere `kagglehub` (pip install kagglehub) y credenciales de Kaggle
(~/.kaggle/kaggle.json o KAGGLE_USERNAME/KAGGLE_KEY).
"""

import os
import sys
from pathlib import Path

import kagglehub

ROOT = Path(__file__).resolve().parents[1]
DATASETS_DIR = ROOT / "datasets"

DATASET = "wikimedia-foundation/wikipedia-structured-contents"


def link_parquets(source_dir, dest_dir, take=1):
    """Hardlinkea los parquets de source_dir a dest_dir (take=N -> 1 de cada N)."""
    dest_dir.mkdir(parents=True, exist_ok=True)
    paths = sorted(source_dir.rglob("*.parquet"))
    linked = 0
    for i, src in enumerate(paths):
        if i % take != 0:
            continue
        dest = dest_dir / src.name
        if dest.exists():
            continue
        try:
            os.link(src, dest)
        except OSError as e:
            print(f"Hardlink falló ({e}); copiando {src.name}...", file=sys.stderr)
            dest.write_bytes(src.read_bytes())
        linked += 1
    print(f"{dest_dir}: {linked} parquets")
    return linked


def main():
    cache_root = Path(kagglehub.dataset_download(DATASET))
    print(f"Dataset en cache: {cache_root}")

    link_parquets(cache_root, DATASETS_DIR / "full")
    link_parquets(cache_root, DATASETS_DIR / "half", take=2)
    link_parquets(cache_root, DATASETS_DIR / "quarter", take=4)


if __name__ == "__main__":
    main()

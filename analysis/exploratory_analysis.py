import kagglehub
import pandas as pd
import pyarrow.dataset as ds

HANDLE = "wikimedia-foundation/wikipedia-structured-contents"
FILES = [
    "enwiki/data/enwiki_namespace_0_00000.parquet",
    "enwiki/data/enwiki_namespace_0_00001.parquet",
    "frwiki/data/frwiki_namespace_0_00000.parquet",
    "frwiki/data/frwiki_namespace_0_00001.parquet",
]

path = {}
for f in FILES:
    path[f] = kagglehub.dataset_download(HANDLE, path=f)
    print(f"Downloaded {f} to {path[f]}")

# --- analysis ---
for name, path in path.items():
    dataset = ds.dataset(path)
    print(f"\n --- {name} ---")
    print(dataset.schema)

    table = dataset.to_table(columns=["name", "url", "abstract", "date_modified"])
    df = table.to_pandas()
    print(f"filas: {len(df)}")
    print(df[["name", "url", "date_modified"]].head())

    df["year"] = pd.to_datetime(df["date_modified"]).dt.year
    print(df[["year"]].value_counts().sort_index())

    pre = df[df["year"] <= 2020]
    post = df[df["year"] > 2020]
    print(f"<=2020: {len(pre)} ({100*len(pre)/len(df):.1f}%)")
    print(f">=2021: {len(post)} ({100*len(post)/len(df):.1f}%)")

    word_counts = pre["abstract"].dropna().str.split().str.len()
    print(f"Palabras por abstract (pre-2021): {word_counts.mean():.1f}")

    bytes_par = post["url"].str.len().mean() + 16
    print(f"buffer (url, count) por art post-2021: {bytes_par:.1f} bytes")
    print(f"proyección dataset completo (~10M arts >=2021): {bytes_par*10e6/1e6:.0f} MB")

"""

El análisis y limpieza de los datos fue realizado en base al siguiente
notebook de kaggle:
https://www.kaggle.com/code/francobar/wikipedia-article-analysis

"""
import pandas as pd

COLUMNS = ["abstract", "date_created", "date_modified", "in_language", "name", "url"]


def get_dataset(dataset_path: str) -> pd.DataFrame:
    df = pd.read_parquet(dataset_path)
    df = df[COLUMNS]
    return df


# Dataset cleanup
def in_language_parse(in_language_column):
    if not isinstance(in_language_column, dict):
        return None
    return in_language_column.get('identifier', None)


def format_language_column(wiki_entry_df: pd.DataFrame) -> None:
    wiki_entry_df["in_language"] = wiki_entry_df["in_language"].apply(in_language_parse)


def cleanup_dataset(dataset: str) -> str:
    df = get_dataset(dataset)
    format_language_column(df)
    name_file = dataset.split(".")[0]
    cleaned_file = f"{name_file}_cleaned.csv"
    df.to_csv(cleaned_file, index=False)
    return cleaned_file


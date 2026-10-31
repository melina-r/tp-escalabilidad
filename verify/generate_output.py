import argparse
import collections
import re
from pathlib import Path

import pandas as pd
from nltk.corpus import stopwords

TOP_SIZE = 20
WORD_REGEX = r'\b\w+\b'
NUMBER_REGEX = r'[+-]?((\d+\.?\d*)|(\.\d+))'
# Source and discussion: https://stackoverflow.com/questions/12643009/regular-expression-for-floating-point-numbers/42629198#


parser = argparse.ArgumentParser(description="Generate verification output files.")
parser.add_argument(
    "dataset",
    nargs="?",
    default="datasets/wikipedia_articles_small.csv",
    help="Path to the input dataset (default: %(default)s)",
)
parser.add_argument(
    "output_dir",
    nargs="?",
    default="output/",
    help="Directory where output files are saved (default: %(default)s)",
)
args = parser.parse_args()
output_dir = Path(args.output_dir)
output_dir.mkdir(parents=True, exist_ok=True)
stop_words = set(stopwords.words('english')) | set(stopwords.words('french'))


def extract_non_stopwords_from_abstract(abstract):
    if not isinstance(abstract, str):
        return []
    words = re.findall(WORD_REGEX, abstract.lower())
    return [word for word in words if word not in stop_words and not re.fullmatch(NUMBER_REGEX, word)]


print(f"Reading dataset from {args.dataset}")
df = pd.read_csv(args.dataset)
df["date_modified"] = pd.to_datetime(df["date_modified"])
df['date_modified_year'] = df['date_modified'].dt.year
print("Dataset read successfully.")
df.info()

print("---------------------------------------------------------------------------#")
# --------------------------------------------------------------------------#
# Url y fecha de modificación para artículos escritos en inglés hasta 2020
# inclusive

df_before_2020 = df[df["date_modified_year"] <= 2020]
df_before_2020_en = df_before_2020[df_before_2020["in_language"] == "en"]

urls_before_2020_en = df_before_2020_en[["url", "date_modified"]]
urls_before_2020_en.to_csv(output_dir / "urls_before_2020_en.csv", index=False, date_format="%Y-%m-%d %H:%M:%S")
print(f"{output_dir / 'urls_before_2020_en.csv'} generated successfully. {len(urls_before_2020_en)} entries.")

# --------------------------------------------------------------------------#
# Listado de palabras únicas compartidas entre cualquier artículo escrito en
# inglés y cualquier artículo escrito en francés.


def fill_language_word_set(df, language):
    language_words = set()
    for abstract in df[df["in_language"] == language]['abstract'].dropna():
        language_words |= set(extract_non_stopwords_from_abstract(abstract))
    return language_words


english_words = fill_language_word_set(df, "en")
french_words = fill_language_word_set(df, "fr")

shared_words = english_words & french_words
shared_words = pd.Series(data=list(english_words & french_words))
shared_words.to_csv(output_dir / "shared_words.csv", index=False)
print(f"{output_dir / 'shared_words.csv'} generated successfully. {len(shared_words)} entries.")

# --------------------------------------------------------------------------#
# Pares (palabra, cantidad) del top 20 palabras más utilizadas entre todos
# los abstracts. Dentro de un mismo abstract las palabras se cuentan una
# sola vez y las palabras triviales (stopwords) se excluyen del top.


words_counter = collections.Counter()
for abstract in df['abstract'].dropna():
    non_stop_words = extract_non_stopwords_from_abstract(abstract)
    words_counter.update(set(non_stop_words))
top_words_df = pd.DataFrame(words_counter.most_common(TOP_SIZE), columns=["word", "count"])
top_words_df.to_csv(output_dir / "top_words.csv", index=False)

print(f"{output_dir / 'top_words.csv'} generated successfully. {len(top_words_df)} entries.")

# --------------------------------------------------------------------------#
# Url y cantidad de palabras de abstract para los artículos escritos a partir
# del 2021 cuya cantidad de palabras en el abstract sea superior al promedio
# de palabras de abstract de todos los artículos escritos hasta el 2020
# inclusive. Se aplica el mismo criterio para contabilizar palabras que la
# query anterior.

# Entries after 2020
df_after_2020_df = df[df['date_modified_year'] > 2020].copy()

# Url and count of all articles modified after 2020 with an abstract word
# count greater than the average of all articles written before or at 2020
def calc_abstract_word_count_average(df):
    count = 0
    total = 0
    for abstract in df['abstract'].dropna():
        total += len(extract_non_stopwords_from_abstract(abstract))
        count += 1
    return total/count

before_2020_abstract_average = calc_abstract_word_count_average(df_before_2020)
df_after_2020_df["abstract_word_count"] = df_after_2020_df["abstract"].apply(lambda abstract: len(extract_non_stopwords_from_abstract(abstract)))
long_articles = df_after_2020_df[df_after_2020_df["abstract_word_count"] > before_2020_abstract_average][["url", "abstract_word_count"]]
long_articles.to_csv(output_dir / "long_articles.csv", index=False)

print(f"{output_dir / 'long_articles.csv'} generated successfully. {len(long_articles)} entries.")

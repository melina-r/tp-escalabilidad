import csv

from verify.generate_expected_outputs import generate_expected_outputs


def test_generate_expected_outputs_matches_pipeline_rules(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "verify.generate_expected_outputs.get_stop_words",
        lambda: {"the", "and", "le"},
    )
    input_csv = tmp_path / "articles.csv"
    rows = [
        ["", "abstract", "date_created", "date_modified", "in_language", "name", "url"],
        ["0", "the alpha alpha beta 42", "", "2019-01-01", "en", "history en", "url-1"],
        ["1", "alpha gamma and", "", "2020-12-31", "fr", "history fr", "url-2"],
        ["2", "delta delta gamma", "", "2021-01-01", "en", "recent en", "url-3"],
        ["3", "delta epsilon zeta", "", "2022-01-01", "fr", "recent fr", "url-4"],
        ["4", "alpha unrelated", "", "2020-01-01", "es", "unsupported", "url-5"],
        ["5", "invalid date", "", "", "en", "invalid date", "url-6"],
    ]
    with input_csv.open("w", encoding="utf-8", newline="") as csv_file:
        csv.writer(csv_file).writerows(rows)

    output_dir = tmp_path / "expected"
    result = generate_expected_outputs(input_csv, output_dir)

    def read_rows(filename):
        with (output_dir / filename).open(encoding="utf-8", newline="") as csv_file:
            return list(csv.reader(csv_file))

    assert read_rows("urls_before_2020_en.csv") == [
        ["url", "date_modified"],
        ["url-1", "2019-01-01"],
    ]
    assert read_rows("shared_words.csv") == [
        ["word"],
        ["alpha"],
        ["delta"],
        ["gamma"],
    ]
    assert read_rows("top_words.csv") == [
        ["word", "count"],
        ["alpha", "2"],
        ["delta", "2"],
        ["gamma", "2"],
        ["beta", "1"],
        ["epsilon", "1"],
        ["zeta", "1"],
    ]
    assert read_rows("long_articles.csv") == [
        ["url", "word_count"],
        ["url-4", "3"],
    ]
    assert result["historical_average"] == 2

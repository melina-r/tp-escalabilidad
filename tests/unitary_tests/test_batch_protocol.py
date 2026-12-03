import pytest

from common.protocol.partial_results import (
    ArticleWordCount,
    BatchResult,
    EofResult,
    WordCount,
    from_bytes,
)


def test_batch_result_round_trips_mixed_data_results():
    results = [
        WordCount("client_1", "word", 2, {"en": 2, "fr": 0}),
        ArticleWordCount("client_1", "https://example.com", 12, 2019),
    ]

    decoded = from_bytes(BatchResult("client_1", results, "test/0").to_tlv())

    assert isinstance(decoded, BatchResult)
    assert decoded.client == "client_1"
    assert len(decoded.results) == 2
    assert isinstance(decoded.results[0], WordCount)
    assert decoded.results[0].word == "word"
    assert isinstance(decoded.results[1], ArticleWordCount)
    assert decoded.results[1].url == "https://example.com"


@pytest.mark.parametrize(
    "items",
    [
        [EofResult("client_1")],
        [WordCount("another_client", "word", 1)],
    ],
)
def test_batch_result_rejects_eof_and_mismatched_client_items(items):
    with pytest.raises(ValueError):
        BatchResult("client_1", items, "test/0")


def test_empty_batch_roundtrips():
    """Las etapas stateless mandan batches vacíos para que el receptor cuente."""
    decoded = from_bytes(BatchResult("client_1", [], "gateway/3.0", emitter_id=0).to_tlv())
    assert (decoded.results, decoded.batch_id, decoded.emitter_id) == ([], "gateway/3.0", 0)

from common.protocol.partial_results import BatchResult, Before2020En, Top20
from gateway.src.message_handler.message_handler import MessageHandler


def test_gateway_expands_batch_results_in_order():
    handler = MessageHandler("client_1")
    batch = BatchResult(
        "client_1",
        [
            Before2020En("client_1", "https://example.com/a", "2019-01-01"),
            Top20("client_1", "word", 42),
        ],
        "gateway/0",
    )

    messages = handler.process_pipeline_messages(batch.to_tlv())

    assert messages == [
        (1, ["https://example.com/a", "2019-01-01"], False),
        (4, ["word", "42"], False),
    ]

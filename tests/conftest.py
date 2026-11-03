# tests/conftest.py
import pytest
from utils.fakes import FakeAckHandler, FakeQueue


@pytest.fixture
def fake_output_queue():
    """Provee una cola limpia para el primer output."""
    return FakeQueue()

@pytest.fixture
def fake_next_queue():
    """Provee una cola limpia para el paso siguiente de la pipeline."""
    return FakeQueue()

@pytest.fixture
def ack_handler():
    """Provee un handler fresco para verificar ack/nack."""
    return FakeAckHandler()

@pytest.fixture
def sample_article_bytes():
    """Ejemplo de bytes de un Artículo válido listo para inyectar en process_data_message."""
    # Sustituir con la construcción real de tu objeto de protocolo
    from common.protocol.partial_results import Article
    article = Article(
        client="client_1",
        url="https://example.com/article1",
        date_created="2019-05-10",
        date_modified="2019-05-10",
        in_language="en",
        name="Sample Article",
        abstract="The spring is located near the palace."
    )
    return article.to_tlv()

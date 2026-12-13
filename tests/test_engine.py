import pytest

from src.generator import generate_single_event
from src.stream_engine import ingest_event_batch, initialize_event_tables


def test_event_generator_structure():
    """Verifies that generated streaming events contain all required schema keys."""
    event = generate_single_event()
    required_keys = [
        "event_id",
        "user_id",
        "event_type",
        "amount",
        "item_id",
        "device",
        "country",
        "event_timestamp",
    ]
    for key in required_keys:
        assert key in event
    assert event["event_type"] in [
        "page_view",
        "add_to_cart",
        "remove_from_cart",
        "purchase",
        "search",
    ]


@pytest.mark.integration
def test_ingest_event_batch(postgres_available):
    """Verifies micro-batch database ingestion."""
    initialize_event_tables()
    mock_batch = [generate_single_event() for _ in range(5)]
    success = ingest_event_batch(mock_batch)
    assert success is True


def test_database_url_escapes_special_characters(monkeypatch):
    from src.db import build_database_url

    monkeypatch.setenv("DB_PASSWORD", "p@ss/word:1")
    url = build_database_url()
    assert url.password == "p@ss/word:1"
    assert url.drivername == "postgresql+psycopg2"

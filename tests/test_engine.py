import pytest
from src.generator import generate_single_event
from src.stream_engine import initialize_event_tables, ingest_event_batch

def test_event_generator_structure():
    """Verifies that generated streaming events contain all required schema keys."""
    event = generate_single_event()
    required_keys = [
        "event_id", "user_id", "event_type", "amount", 
        "item_id", "device", "country", "event_timestamp"
    ]
    for key in required_keys:
        assert key in event
    assert event["event_type"] in ["page_view", "add_to_cart", "remove_from_cart", "purchase", "search"]

def test_ingest_event_batch():
    """Verifies micro-batch database ingestion."""
    initialize_event_tables()
    mock_batch = [generate_single_event() for _ in range(5)]
    success = ingest_event_batch(mock_batch)
    assert success is True
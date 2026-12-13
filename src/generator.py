import random
import uuid
from collections.abc import Generator
from datetime import datetime, timezone
from typing import Any

EVENT_TYPES = ["page_view", "add_to_cart", "remove_from_cart", "purchase", "search"]
DEVICE_TYPES = ["desktop", "mobile", "tablet"]
COUNTRIES = ["US", "IN", "UK", "DE", "CA", "FR"]


def generate_single_event() -> dict[str, Any]:
    """Generates a synthetic real-time event payload."""
    event_type = random.choice(EVENT_TYPES)
    user_id = f"user_{random.randint(1000, 9999)}"
    amount = round(random.uniform(10.0, 500.0), 2) if event_type == "purchase" else 0.0
    item_id = (
        f"item_{random.randint(100, 999)}" if event_type in ["add_to_cart", "purchase"] else None
    )

    return {
        "event_id": str(uuid.uuid4()),
        "user_id": user_id,
        "event_type": event_type,
        "amount": amount,
        "item_id": item_id,
        "device": random.choice(DEVICE_TYPES),
        "country": random.choice(COUNTRIES),
        "event_timestamp": datetime.now(timezone.utc),
    }


def event_stream_generator(batch_size: int = 500) -> Generator[list[dict[str, Any]], None, None]:
    """Generates continuous micro-batches of event records."""
    while True:
        batch = [generate_single_event() for _ in range(batch_size)]
        yield batch


if __name__ == "__main__":
    sample = generate_single_event()
    print("--- Generated Streaming Event Sample ---")
    print(sample)

import pytest
from sqlalchemy import text


@pytest.fixture(scope="session")
def postgres_available():
    """Skips database tests when no PostgreSQL server is reachable."""
    from src.db import get_db_engine

    try:
        with get_db_engine().connect() as conn:
            conn.execute(text("SELECT 1"))
    except Exception as exc:  # pragma: no cover - depends on local setup
        pytest.skip(f"PostgreSQL not reachable: {exc.__class__.__name__}")

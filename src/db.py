"""Shared PostgreSQL connection handling."""

import os
from functools import lru_cache

from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy.engine import URL, Engine

load_dotenv()


def build_database_url() -> URL:
    """Builds the connection URL from environment variables.

    ``URL.create`` escapes special characters in the password (``@``, ``/``, ``:``),
    which plain f-string formatting does not.
    """
    return URL.create(
        drivername="postgresql+psycopg2",
        username=os.getenv("DB_USER", "postgres"),
        password=os.getenv("DB_PASSWORD", "postgres"),
        host=os.getenv("DB_HOST", "localhost"),
        port=int(os.getenv("DB_PORT", "5432")),
        database=os.getenv("DB_NAME", "streaming_events_db"),
    )


@lru_cache(maxsize=1)
def get_db_engine() -> Engine:
    """Returns a process-wide engine so every micro-batch reuses one connection pool."""
    return create_engine(build_database_url(), pool_pre_ping=True)

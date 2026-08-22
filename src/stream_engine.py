import os
import logging
from typing import List, Dict, Any
import pandas as pd
from sqlalchemy import create_engine, text # type: ignore
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler()],
)
logger = logging.getLogger(__name__)


def get_db_engine():
    """Creates SQLAlchemy database engine from environment variables."""
    db_user = os.getenv("DB_USER", "postgres")
    db_password = os.getenv("DB_PASSWORD", "postgres")
    db_host = os.getenv("DB_HOST", "localhost")
    db_port = os.getenv("DB_PORT", "5432")
    db_name = os.getenv("DB_NAME", "streaming_events_db")

    url = f"postgresql://{db_user}:{db_password}@{db_host}:{db_port}/{db_name}"
    return create_engine(url)


def initialize_event_tables():
    """Initializes target table and indexes in PostgreSQL if they do not exist."""
    engine = get_db_engine()
    create_table_query = """
    CREATE TABLE IF NOT EXISTS streaming_events (
        event_id UUID PRIMARY KEY,
        user_id VARCHAR(50) NOT NULL,
        event_type VARCHAR(50) NOT NULL,
        amount NUMERIC(10, 2),
        item_id VARCHAR(50),
        device VARCHAR(20),
        country VARCHAR(10),
        event_timestamp TIMESTAMPTZ NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_event_type ON streaming_events(event_type);
    CREATE INDEX IF NOT EXISTS idx_event_timestamp ON streaming_events(event_timestamp);
    """
    with engine.begin() as conn:
        conn.execute(text(create_table_query))
    logger.info("PostgreSQL database initialized with 'streaming_events' table and indexes.")


def ingest_event_batch(batch: List[Dict[str, Any]]) -> bool:
    """Ingests a micro-batch of events into PostgreSQL."""
    if not batch:
        return False

    df = pd.DataFrame(batch)
    engine = get_db_engine()

    try:
        df.to_sql(
            name="streaming_events",
            con=engine,
            if_exists="append",
            index=False,
            method="multi"
        )
        logger.info(f"Ingested micro-batch of {len(df)} events into PostgreSQL.")
        return True
    except Exception as e:
        logger.error(f"Failed to ingest event micro-batch: {e}")
        raise e


def archive_events_to_parquet(output_dir: str = "data/parquet_archive") -> str:
    """Extracts events from PostgreSQL and writes partitioned Apache Parquet files."""
    engine = get_db_engine()
    query = "SELECT * FROM streaming_events"
    
    df = pd.read_sql(query, con=engine)
    if df.empty:
        logger.warning("No data found in PostgreSQL to archive.")
        return ""

    # Parse timestamp and extract partition keys
    df["event_timestamp"] = pd.to_datetime(df["event_timestamp"])
    df["year"] = df["event_timestamp"].dt.year
    df["month"] = df["event_timestamp"].dt.month

    os.makedirs(output_dir, exist_ok=True)

    # Export partitioned Parquet dataset using PyArrow
    df.to_parquet(
        path=output_dir,
        engine="pyarrow",
        compression="snappy",
        partition_cols=["year", "month", "event_type"],
        index=False
    )
    logger.info(f"Successfully archived {len(df)} rows into Parquet files at '{output_dir}'.")
    return output_dir


if __name__ == "__main__":
    from generator import generate_single_event
    initialize_event_tables()
    sample_batch = [generate_single_event() for _ in range(10)]
    ingest_event_batch(sample_batch)
    archive_events_to_parquet()
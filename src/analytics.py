import os
import time
import logging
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
    db_user = os.getenv("DB_USER", "postgres")
    db_password = os.getenv("DB_PASSWORD", "postgres")
    db_host = os.getenv("DB_HOST", "localhost")
    db_port = os.getenv("DB_PORT", "5432")
    db_name = os.getenv("DB_NAME", "streaming_events_db")

    url = f"postgresql://{db_user}:{db_password}@{db_host}:{db_port}/{db_name}"
    return create_engine(url)


def run_postgres_analytics() -> pd.DataFrame:
    """Executes real-time aggregation queries on PostgreSQL."""
    engine = get_db_engine()
    query = """
    SELECT 
        event_type,
        device,
        COUNT(*) AS total_events,
        ROUND(SUM(amount)::numeric, 2) AS total_revenue,
        ROUND(AVG(amount)::numeric, 2) AS avg_transaction_value
    FROM streaming_events
    GROUP BY event_type, device
    ORDER BY total_revenue DESC;
    """
    
    start_time = time.time()
    df = pd.read_sql(query, con=engine)
    elapsed = round((time.time() - start_time) * 1000, 2)
    logger.info(f"⚡ PostgreSQL analytics completed in {elapsed} ms.")
    return df


def run_parquet_analytics(parquet_path: str = "data/parquet_archive") -> pd.DataFrame:
    """Executes analytical aggregations directly on partitioned Parquet files using Pandas/PyArrow."""
    if not os.path.exists(parquet_path):
        logger.warning(f"Parquet archive path '{parquet_path}' does not exist.")
        return pd.DataFrame()

    start_time = time.time()
    df_parquet = pd.read_parquet(parquet_path, engine="pyarrow")
    
    # Perform aggregation on Parquet dataset
    result = (
        df_parquet.groupby(["event_type", "device"])
        .agg(
            total_events=("event_id", "count"),
            total_revenue=("amount", "sum"),
            avg_transaction_value=("amount", "mean"),
        )
        .reset_index()
        .sort_values(by="total_revenue", ascending=False)
    )
    
    elapsed = round((time.time() - start_time) * 1000, 2)
    logger.info(f"⚡ Parquet archive analytics completed in {elapsed} ms.")
    return result


if __name__ == "__main__":
    print("\n--- Real-Time PostgreSQL Analytics ---")
    df_pg = run_postgres_analytics()
    print(df_pg.head())

    print("\n--- Parquet Archive Analytics ---")
    df_pq = run_parquet_analytics()
    print(df_pq.head())
import logging
import sys
import time

from src.analytics import run_parquet_analytics, run_postgres_analytics
from src.generator import event_stream_generator
from src.stream_engine import (
    archive_events_to_parquet,
    ingest_event_batch,
    initialize_event_tables,
)

# Configure logging to write to both stdout and logs/pipeline.log
file_handler = logging.FileHandler("logs/pipeline.log", mode="a")
file_handler.setLevel(logging.INFO)

stream_handler = logging.StreamHandler(sys.stdout)
stream_handler.setLevel(logging.INFO)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[stream_handler, file_handler],
    force=True,
)
logger = logging.getLogger("Streaming_Ingestion_Orchestrator")


def run_streaming_pipeline(total_batches: int = 5, batch_size: int = 500):
    """Orchestrates real-time event ingestion, storage archiving, and analytics benchmarking."""
    start_time = time.time()
    logger.info("==========================================")
    logger.info("🚀 Starting Streaming Event Ingestion Engine")
    logger.info("==========================================")

    # Step 1: Initialize Database Schema
    initialize_event_tables()

    # Step 2: Stream Micro-Batches into PostgreSQL
    generator = event_stream_generator(batch_size=batch_size)
    total_events_ingested = 0

    for batch_num in range(1, total_batches + 1):
        batch = next(generator)
        logger.info(
            f"Stream Iteration {batch_num}/{total_batches}: Ingesting {len(batch)} events..."
        )
        ingest_event_batch(batch)
        total_events_ingested += len(batch)
        time.sleep(0.5)  # Simulate real-time streaming delay between micro-batches

    # Step 3: Archive Historical Data to Parquet Lakehouse
    logger.info("📦 Archiving event dataset into partitioned Parquet files...")
    archive_events_to_parquet()

    # Step 4: Run Analytics & Benchmarks
    logger.info("📊 Running analytics aggregations across storage layers...")
    run_postgres_analytics()
    run_parquet_analytics()

    elapsed = round(time.time() - start_time, 2)
    logger.info("==========================================")
    logger.info(
        f"✅ Ingestion complete! Processed {total_events_ingested} streaming events in {elapsed}s."
    )
    logger.info("==========================================")


if __name__ == "__main__":
    run_streaming_pipeline(total_batches=5, batch_size=500)

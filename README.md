# ⚡ Streaming Event Ingestion Engine — PostgreSQL + Parquet Analytics Pipeline

[![CI](https://github.com/sohamdeokar101-coder/streaming-postgres-parquet/actions/workflows/ci.yml/badge.svg)](https://github.com/sohamdeokar101-coder/streaming-postgres-parquet/actions/workflows/ci.yml) ![Python](https://img.shields.io/badge/python-3.10%2B-blue) [![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)


A production-style **real-time streaming data engineering pipeline** built with **Python, PostgreSQL, Pandas, PyArrow, and Parquet** that simulates event ingestion, stores streaming micro-batches into PostgreSQL, archives historical data into partitioned Parquet files, and performs analytics across both storage layers.

> A complete end-to-end mini streaming ingestion engine demonstrating real-time event generation, database ingestion, data lake archiving, partitioning, logging, analytics benchmarking, and automated testing.

---

## 📌 Project Overview

Modern data platforms ingest millions of events every minute from applications, IoT devices, payment systems, and user interactions. This project recreates a simplified version of that workflow.

The pipeline:

- Generates synthetic streaming events.
- Processes data in **micro-batches**.
- Loads events into **PostgreSQL**.
- Archives data into a **partitioned Parquet data lake**.
- Executes analytics from both PostgreSQL and Parquet.
- Measures execution performance for each storage layer.

The project follows a modular data engineering architecture and is suitable for learning concepts behind Kafka-style streaming systems before introducing distributed technologies like Spark or Flink.

---

# 🚀 Architecture

```text
                     Synthetic Event Generator
                               │
                               ▼
                 Streaming Micro-Batches (500 Events)
                               │
                               ▼
                PostgreSQL Streaming Events Table
                               │
                ┌──────────────┴──────────────┐
                ▼                             ▼
       SQL Analytics Engine          Parquet Archiver
                │                             │
                ▼                             ▼
      Aggregated Metrics            Partitioned Data Lake
                │                             │
                └──────────────┬──────────────┘
                               ▼
                    Performance Benchmark Report
```

---

## ✨ Features

- ✅ Real-time synthetic event streaming simulation.
- ✅ Micro-batch ingestion into PostgreSQL.
- ✅ Automatic database and index creation.
- ✅ Historical event archiving into partitioned Parquet files.
- ✅ Partitioning by event date for efficient querying.
- ✅ Analytics from PostgreSQL and Parquet storage.
- ✅ Execution time benchmarking for storage comparison.
- ✅ Structured logging with pipeline execution history.
- ✅ Modular Python package structure.
- ✅ Unit testing with PyTest.

---

# 🛠️ Tech Stack

| Category | Technologies |
|----------|--------------|
| Language | Python 3.13 |
| Database | PostgreSQL |
| Storage Format | Apache Parquet |
| Data Processing | Pandas |
| Parquet Engine | PyArrow |
| ORM / DB Connector | SQLAlchemy + Psycopg |
| Configuration | python-dotenv |
| Testing | PyTest |
| Logging | Python Logging Module |

---

# 📁 Project Structure

```text
streaming-postgres-parquet/
│
├── data/
│   ├── parquet_archive/          # Partitioned Parquet dataset
│   └── streaming_events.db        # Generated archive metadata
│
├── logs/
│   └── pipeline.log               # Pipeline execution logs
│
├── src/
│   ├── generator.py               # Synthetic event generator
│   ├── stream_engine.py           # PostgreSQL ingestion engine
│   ├── analytics.py               # Analytics for PostgreSQL & Parquet
│   └── __init__.py
│
├── tests/
│   ├── test_engine.py
│   └── __init__.py
│
├── main.py                        # Pipeline entry point
├── requirements.txt               # Project dependencies
├── .env                           # Database configuration
├── .gitignore
└── README.md
```

---

# ⚙️ Pipeline Workflow

## Step 1 — Streaming Event Generation

The generator continuously creates synthetic application events containing fields like:

| Column | Description |
|--------|-------------|
| event_id | Unique event identifier |
| user_id | Simulated user |
| event_type | Click, Purchase, Login, View, Add to Cart |
| product_category | Product category |
| device | Mobile, Desktop, Tablet |
| country | User country |
| amount | Purchase amount |
| timestamp | Event timestamp |

Each execution simulates **500 streaming events per iteration**.

Example micro-batch:

```python
500 Events
↓
500 Events
↓
500 Events
↓
500 Events
↓
500 Events
```

**Total Events:** `2500`

---

## Step 2 — PostgreSQL Streaming Ingestion

Every micro-batch is inserted into PostgreSQL.

Features implemented:

- Automatic table creation.
- Index creation.
- Bulk inserts.
- Timestamp preservation.
- Structured logging.

Example log:

```text
Stream Iteration 1/5: Ingesting 500 events...
Ingested micro-batch of 500 events into PostgreSQL.
```

---

## Step 3 — Partitioned Parquet Archiving

After streaming finishes, PostgreSQL data is exported into a Parquet data lake.

### Partition Strategy

```
data/parquet_archive/

event_date=2026-08-28/
    part-00001.parquet

event_date=2026-08-29/
    part-00002.parquet
```

Benefits:

- Efficient reads.
- Predicate pushdown.
- Smaller scan size.
- Data lake friendly structure.

---

## Step 4 — Analytics Layer

The analytics module executes identical aggregations on:

### PostgreSQL

- Event count
- Revenue
- Event type distribution
- Country distribution

### Parquet

Reads archived partitions using PyArrow and Pandas and executes identical aggregations.

---

## Step 5 — Performance Benchmarking

The pipeline compares analytics execution time.

Example output:

```text
PostgreSQL Analytics : 22.46 ms

Parquet Analytics    : 15.01 ms
```

Useful for understanding analytical storage trade-offs.

---

# 📊 Example Pipeline Execution

```bash
python main.py
```

Expected output:

```text
==========================================
🚀 Starting Streaming Event Ingestion Engine
==========================================

PostgreSQL database initialized.

Stream Iteration 1/5
Ingested micro-batch of 500 events.

...

📦 Archiving event dataset into partitioned Parquet files...

Successfully archived 5025 rows into Parquet files.

📊 Running analytics aggregations...

⚡ PostgreSQL analytics completed in 22.46 ms.

⚡ Parquet archive analytics completed in 15.01 ms.

==========================================
✅ Ingestion complete!
Processed 2500 streaming events in 3.68s.
==========================================
```

---

# 🗄️ PostgreSQL Schema

The streaming table stores all incoming events.

<table><table-section header><table-row header><table-cell header>Column</table-cell><table-cell header>Type</table-cell></table-row></table-section><table-row><table-cell>event_id</table-cell><table-cell>UUID / String</table-cell></table-row><table-row><table-cell>user_id</table-cell><table-cell>Integer</table-cell></table-row><table-row><table-cell>event_type</table-cell><table-cell>VARCHAR</table-cell></table-row><table-row><table-cell>product_category</table-cell><table-cell>VARCHAR</table-cell></table-row><table-row><table-cell>device</table-cell><table-cell>VARCHAR</table-cell></table-row><table-row><table-cell>country</table-cell><table-cell>VARCHAR</table-cell></table-row><table-row><table-cell>amount</table-cell><table-cell>FLOAT</table-cell></table-row><table-row><table-cell>event_timestamp</table-cell><table-cell>TIMESTAMP</table-cell></table-row></table>

### Indexes Created

- `event_timestamp`
- `event_type`
- `user_id`

These improve filtering and aggregation performance.

---

# 📂 Parquet Data Lake

The archive is written using **Apache Parquet**.

### Why Parquet?

- Columnar storage.
- Compression.
- Faster analytical scans.
- Compatible with Spark, DuckDB, Snowflake, Athena, BigQuery, and Databricks.

### Benefits Demonstrated

- Partition pruning.
- Reduced storage.
- Faster analytics.

---

# 📈 Analytics Performed

### PostgreSQL Aggregations

- Total events processed.
- Total purchase revenue.
- Event counts by event type.
- Revenue by country.
- Device usage statistics.

### Parquet Aggregations

Same metrics executed directly from Parquet files for comparison.

---

# 📉 Storage Layer Comparison

| Feature | PostgreSQL | Parquet |
|----------|------------|----------|
| Streaming Writes | ✅ Excellent | ❌ Not optimized |
| Transactions | ✅ ACID | ❌ No transactions |
| Historical Storage | ⚠️ Moderate | ✅ Excellent |
| Analytics | ✅ Good | ✅ Very Fast |
| Compression | ❌ Limited | ✅ Built-in |
| Data Lake Ready | ❌ No | ✅ Yes |

---

# 🧪 Running Tests

Execute unit tests using PyTest.

```bash
pytest
```

Run with verbose output:

```bash
pytest -v
```

The tests validate:

- Event generation.
- Database ingestion.
- Analytics functions.
- Pipeline integrity.

---

# ⚙️ Installation & Setup

## 1. Clone Repository

```bash
git clone https://github.com/your-username/streaming-postgres-parquet.git

cd streaming-postgres-parquet
```

## 2. Create Virtual Environment

### macOS / Linux

```bash
python3 -m venv venv

source venv/bin/activate
```

### Windows

```bash
python -m venv venv

venv\Scripts\activate
```

## 3. Install Dependencies

```bash
pip install -r requirements.txt
```

---

# 🐘 PostgreSQL Configuration

Create a `.env` file.

```env
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=streaming_db
POSTGRES_USER=postgres
POSTGRES_PASSWORD=your_password
```

Ensure PostgreSQL is running.

---

# ▶️ Run the Pipeline

```bash
python main.py
```

Pipeline stages:

1. Initialize PostgreSQL.
2. Generate streaming events.
3. Insert micro-batches.
4. Archive to Parquet.
5. Execute analytics.
6. Print benchmark summary.

---

# 📊 Output Artifacts

After execution the project creates:

<table><table-section header><table-row header><table-cell header>Artifact</table-cell><table-cell header>Description</table-cell></table-row></table-section><table-row><table-cell><code>logs/pipeline.log</code></table-cell><table-cell>Complete execution logs.</table-cell></table-row><table-row><table-cell><code>data/parquet_archive/</code></table-cell><table-cell>Partitioned Parquet data lake.</table-cell></table-row><table-row><table-cell>PostgreSQL Table</table-cell><table-cell>Streaming events stored in PostgreSQL.</table-cell></table-row></table>

---

# 📚 Key Data Engineering Concepts Demonstrated

- Streaming ingestion simulation.
- Micro-batch processing.
- Transactional database ingestion.
- Columnar storage with Parquet.
- Data partitioning.
- Storage benchmarking.
- ETL/ELT architecture.
- Logging and observability.
- Modular pipeline design.
- Automated testing.

---

# 🎯 Learning Outcomes

This project demonstrates practical implementation of:

- Python Data Engineering pipelines.
- PostgreSQL ingestion workflows.
- Real-time streaming simulation.
- Parquet-based data lake architecture.
- Analytics across operational and analytical storage.
- Performance benchmarking between storage layers.

It serves as a foundation before moving to **Kafka, Spark Structured Streaming, Apache Flink, Airflow, DuckDB, Delta Lake, or Snowflake**.

---

# 🚀 Future Improvements

- Apache Kafka producer and consumer integration.
- Apache Spark Structured Streaming.
- DuckDB analytics over Parquet.
- Airflow DAG orchestration.
- Docker Compose for PostgreSQL + Pipeline.
- Grafana + Prometheus monitoring.
- Incremental Parquet snapshots.
- Great Expectations data quality checks.
- dbt transformation layer.
- S3-compatible object storage for the data lake.

---

# 👨‍💻 Author

**Soham Deokar**

M.Sc. Web & Data Science — University of Koblenz

Data Engineering • Data Analytics • Machine Learning • Cloud • Process Mining

> If you found this project useful, consider giving it a ⭐ on GitHub.

---

## 🧪 Development

```bash
cp .env.example .env   # then fill in your local settings (never commit .env)
pip install ruff pytest
ruff check .      # lint
ruff format .     # auto-format
pytest            # run the test suite
```

Every push and pull request runs the same checks in GitHub Actions (`.github/workflows/ci.yml`).

## 📄 License

Released under the [MIT License](LICENSE).

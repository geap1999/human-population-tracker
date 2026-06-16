# 🌍 Human Population Tracker

A real-time global demographic simulation and analytical pipeline built for the ESILV ETL & Pipeline Orchestration course. It combines streaming and batch processing to simulate population events (births/deaths) across five countries and serve actionable analytics through a live dashboard.

## Architecture Overview

```
                                ┌───────────────────┐
                                │  01_produce.py    │
                                │  (Host machine)   │
                                │                   │
                                │  Generates BIRTH/ │
                                │  DEATH events at  │
                                │  per-country rates│
                                └────────┬──────────┘
                                         │ JSON: {country, event_type, ...}
                                         ▼
                                ┌───────────────────┐
                                │      Kafka        │
                                │  (Event Buffer)   │
                                │                   │
                                │  Durable queue    │
                                │  Decouples producer│
                                │  from consumer    │
                                └────────┬──────────┘
                                         │
                                         ▼
                                ┌───────────────────┐
                                │   Apache Flink    │
                                │  (Stream Processor)│
                                │                   │
                                │  30s tumbling     │
                                │  windows → counts │
                                │  per country/type │
                                └────────┬──────────┘
                                         │ JSON files: {country, count, window}
                                         ▼
                                ┌───────────────────┐
                                │      MinIO        │
                                │  (S3 Data Lake)   │
                                │                   │
                                │  raw/stream_counts│
                                │  gold/parquet     │
                                └──┬──────────┬─────┘
                                   │          │
                    ┌──────────────┘          └──────────────┐
                    ▼                                        ▼
    ┌───────────────────────┐                  ┌───────────────────────┐
    │    Apache Spark       │                  │    dbt + DuckDB       │
    │    (Batch Join)       │                  │    (Transform + OLAP) │
    │                       │                  │                       │
    │  Reads all raw JSONs  │                  │  stg view (reads S3)  │
    │  Joins with WB data   │                  │  fct table (join+agg) │
    │  Writes gold parquet  │                  │  Stored in .duckdb    │
    └───────────┬───────────┘                  └───────────┬───────────┘
                │                                          │
                │            ┌──────────────────┐          │
                │            │     Airflow      │          │
                │            │  (Orchestrator)  │          │
                │            │                  │          │
                │            │  Every 10 min:   │          │
                │            │  Spark → seed    │          │
                │            │  → dbt run       │          │
                │            └──────────────────┘          │
                │                                          │
                └──────────────────┬───────────────────────┘
                                   │ read_parquet / SELECT
                                   ▼
                         ┌───────────────────┐
                         │    Streamlit      │
                         │    (Dashboard)    │
                         │                   │
                         │  Tab 1: Raw stream│
                         │  Tab 2: Spark gold│
                         │  Tab 3: dbt facts │
                         │  Plotly charts    │
                         └───────────────────┘
```

### Logical Layers

| Layer               | Technology            | Role                                                  |
|---------------------|-----------------------|-------------------------------------------------------|
| **Ingestion**       | Python + Kafka        | Simulates BIRTH/DEATH events at realistic UN rates     |
| **Streaming**       | Apache Flink (PyFlink)| Consumes events, computes 30-second tumbling windows   |
| **Storage (Lake)**  | MinIO (S3-compatible) | Append-only JSON logs + gold Parquet datasets          |
| **Orchestration**   | Apache Airflow        | Schedules Spark → dbt pipeline every 10 minutes        |
| **Batch Compute**   | Apache Spark          | Joins stream counts with World Bank metadata           |
| **Transformation**  | dbt + DuckDB          | SQL-based ELT: staging views → fact tables             |
| **Serving**         | Streamlit + DuckDB    | Live dashboard with Plotly charts & KPI metrics        |

---

## Component Details

### 1. Kafka — Event Bus

- **Topic**: `population-events` (2 partitions, auto-created)
- **Producer** (`scripts/01_produce.py`): Generates realistic demographic events using UN-scaled frequency rates for 5 countries (India, USA, France, Nigeria, Brazil). Speed modes: `slow`, `normal`, `burst`.
- **Message format**:
  ```json
  {
    "timestamp": 1717600000,
    "event_id": "b37482c3-d8e6-47d1-9302-1e07cdbb781a",
    "country": "France",
    "event_type": "BIRTH"
  }
  ```

### 2. Flink — Streaming Compute

- **Job** (`jobs/02_flink_job.py`): A PyFlink DataStream job that:
  - Reads from Kafka (`population-events`)
  - Parses JSON events via `PopulationEventParser` (FlatMapFunction)
  - Groups by `(country, event_type)` key
  - Computes **30-second tumbling windows** with reduce aggregation
  - Writes windowed counts to **MinIO** as JSON files under `raw/stream_counts/`
- **Output format** (stored in MinIO):
  ```json
  {
    "country": "India",
    "event_type": "BIRTH",
    "event_count": 27,
    "window_start": "2026-06-16T12:00:00+00:00",
    "window_end": "2026-06-16T12:00:30+00:00"
  }
  ```

### 3. MinIO — Data Lake (S3-Compatible)

- Acts as the project's **data lake**, storing:
  - `raw/stream_counts/` — Flink's windowed JSON files (streaming layer)
  - `gold/population_summary.parquet` — Spark's batch output (analytical layer)
- dbt and DuckDB read directly from MinIO via the `httpfs` extension (S3 protocol)
- Spark reads/writes using Hadoop S3A filesystem connector
- **Console**: http://localhost:9001 (minioadmin / minioadmin123)

### 4. Spark — Batch Compute

- **Job** (`scripts/03_spark_baseline.py`): A PySpark batch job that:
  - Reads all Flink windowed JSON from `s3a://population-lake/raw/stream_counts/`
  - Reads static World Bank metadata from CSV (`world_bank_metrics.csv`)
  - Aggregates births/deaths per country
  - Joins with GDP, life expectancy, and continent metadata
  - Writes gold Parquet to `s3a://population-lake/gold/population_summary.parquet`
- **Self-dispatching**: When run from the host, it automatically `docker exec`s into the Spark container
- Runs on a Spark standalone cluster (1 master + 1 worker)

### 5. dbt — Data Build Tool (ELT)

- **Models**:
  - `stg_population_stream` (view): Reads raw JSON from MinIO via DuckDB's `read_json_auto('s3://...')`
  - `fct_population_summary` (table): Joins streaming aggregates with the `population_metrics` seed (World Bank data), producing `births`, `deaths`, `net_change`, plus economic indicators
- **Seed**: `population_metrics.csv` — static country reference data loaded via `dbt seed`
- **Profiles**: Configured to use DuckDB with MinIO S3 settings for direct lake queries
- Orchestrated by Airflow: `dbt seed` → `dbt run`

### 6. DuckDB — OLAP Engine

- Database file mounted at `/duckdb/population_tracker.duckdb` (shared volume)
- The dbt models materialize tables/views inside DuckDB
- The Streamlit dashboard queries DuckDB directly (read-only) for sub-second analytics
- Uses the `httpfs` extension to read directly from MinIO S3

### 7. Airflow — Orchestration

- **DAG**: `population_tracker` (runs every 10 minutes)
- **Tasks**: `spark_batch` → `dbt_seed` → `dbt_run`
- The Spark task calls `scripts/03_spark_baseline.py` via `docker exec` into the Spark container
- The dbt tasks run `dbt seed` and `dbt run` inside the Airflow container (which has `dbt-duckdb` installed)
- **Web UI**: http://localhost:8080 (admin / admin)

### 8. Streamlit — Dashboard

- **App** (`scripts/05_dashboard.py`): A three-tab live dashboard:
  - **🔴 Live Stream**: Shows Flink window counts over time (line chart) and raw event data
  - **🟠 Spark Gold Layer**: Displays the Spark batch join output (gold parquet)
  - **🟢 dbt Analytics**: KPIs (total births, deaths, net change), bar charts by country, scatter plot of GDP vs net change, and the full analytical table
- Uses Plotly for interactive charts
- DuckDB connection is read-only for safety
- **URL**: http://localhost:8501

---

## Data Schema

### Static Reference (`world_bank_metrics.csv`)

| country_name   | country_code | gdp_per_capita | life_expectancy | continent      |
|----------------|-------------|---------------|-----------------|----------------|
| France         | FRA         | 43500         | 82.5            | Europe         |
| India          | IND         | 2400          | 67.2            | Asia           |
| United States  | USA         | 76000         | 77.3            | North America  |
| Nigeria        | NGA         | 2100          | 52.7            | Africa         |
| Brazil         | BRA         | 8900          | 72.8            | South America  |

---

## Prerequisites

- **Docker** & **Docker Compose** v2+
- **Python 3.10+** (for local scripts: producer, setup)
- **uv** (Python package manager, optional but recommended)

---

## Quick Start

### 1. Setup

```bash
# Install dependencies and create volume directories
python setup.py
# or: uv run python setup.py
```

### 2. Start All Services

```bash
docker compose up -d --build
```

Wait ~2-3 minutes for all health checks to pass. Verify with `docker compose ps`.

### 3. Start the Pipeline

```bash
# Submit Flink job + start the event producer
python run_pipeline.py              # normal speed
python run_pipeline.py --mode slow  # slow (easy to watch)
python run_pipeline.py --mode burst # burst (load test)
```

### 4. Trigger the Orchestration

Open Airflow at http://localhost:8080 (admin / admin), enable the `population_tracker` DAG, or trigger it manually.

### 5. View the Dashboard

Open http://localhost:8501 for the live Streamlit dashboard.

---

## Service Endpoints

| Service          | URL                          | Credentials                |
|------------------|------------------------------|----------------------------|
| Airflow          | http://localhost:8080        | admin / admin              |
| Flink Dashboard  | http://localhost:8082        | —                          |
| Spark Master UI  | http://localhost:8084        | —                          |
| MinIO Console    | http://localhost:9001        | minioadmin / minioadmin123 |
| Streamlit        | http://localhost:8501        | —                          |

---

## Project Structure

```
.
├── docker-compose.yml          # All services (Kafka, Flink, Spark, MinIO, Airflow, Streamlit)
├── flink.Dockerfile            # Flink image with PyFlink, Kafka & MinIO connectors
├── setup.py                    # Pre-flight: creates volumes, .env, detects Docker GID
├── run_pipeline.py             # One-shot: submits Flink job + starts producer
├── pyproject.toml              # Python project metadata & dependencies
│
├── scripts/
│   ├── 01_produce.py           # Kafka producer (population event simulator)
│   ├── 03_spark_baseline.py    # Spark batch job (join + gold parquet)
│   ├── 04_dbt_run.py           # Wrapper to run dbt via Airflow container
│   ├── 05_dashboard.py         # Streamlit dashboard
│   └── data/
│       └── world_bank_metrics.csv  # Static country reference data
│
├── jobs/
│   └── 02_flink_job.py         # PyFlink streaming job (Kafka → window → MinIO)
│
├── dags/
│   └── population_pipeline.py  # Airflow DAG (Spark → dbt seed → dbt run)
│
├── dbt/population_tracker/
│   ├── dbt_project.yml         # dbt project config
│   ├── profiles.yml            # DuckDB + MinIO connection profile
│   ├── seeds/
│   │   └── population_metrics.csv  # Seed data for dbt
│   └── models/
│       ├── staging/
│       │   └── stg_population_stream.sql   # Staging view (reads MinIO JSON)
│       └── marts/
│           └── fct_population_summary.sql  # Fact table (stream + metadata join)
│
└── volumes/                    # Docker volume mounts (gitignored)
    ├── kafka/
    ├── minio/
    ├── duckdb/
    └── airflow/
```

---

## Pipeline Lifecycle

1. **`01_produce.py`** continuously publishes simulated BIRTH/DEATH events to Kafka topic `population-events`
2. **`02_flink_job.py`** (submitted once, runs forever) consumes from Kafka, computes 30-second tumbling window counts per `(country, event_type)`, and persists results as JSON files to MinIO
3. Every 10 minutes, **Airflow** triggers:
   - **Spark** (`03_spark_baseline.py`): Reads all Flink window JSONs from MinIO, joins with World Bank CSV metadata, writes gold Parquet
   - **dbt seed**: Loads static `population_metrics.csv` into DuckDB
   - **dbt run**: Materializes `stg_population_stream` (view) and `fct_population_summary` (table) in DuckDB, reading directly from MinIO
4. **`05_dashboard.py`** queries DuckDB (read-only) for live analytics across all three layers

---

## Tech Stack

| Category        | Technology                          |
|-----------------|-------------------------------------|
| Messaging       | Apache Kafka 4.0                    |
| Stream Compute  | Apache Flink 1.20 (PyFlink)         |
| Object Storage  | MinIO (S3-compatible)               |
| Batch Compute   | Apache Spark 4.0 (PySpark)          |
| Orchestration   | Apache Airflow 3.2                  |
| Transformation  | dbt 1.11 + dbt-duckdb adapter       |
| OLAP / Serving  | DuckDB 1.5                          |
| Dashboard       | Streamlit 1.45 + Plotly             |
| Containerization| Docker Compose                      |

---

## Troubleshooting

- **DuckDB lock errors**: If you see `IO Error: Could not set lock on file`, another process is writing to the DuckDB file. The dashboard uses `read_only=True` to avoid this. Ensure no other processes open the file in write mode.
- **Spark "No such file"**: Ensure the `world_bank_metrics.csv` is at `/opt/spark/work-dir/data/` inside the container (mounted via `./scripts:/opt/spark/work-dir`).
- **Flink job not starting**: Check `docker compose logs flink-jobmanager`. Ensure Kafka is healthy first (`docker compose ps kafka`).
- **Airflow DAGs not appearing**: Check that the `airflow-init` service completed successfully and volume permissions are correct (`chmod -R 777 volumes/airflow/logs`).
- **MinIO bucket missing**: The Flink job creates `population-lake` automatically on startup via `_ensure_bucket()`.

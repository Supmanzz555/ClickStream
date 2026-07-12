# Clickstream Analytics Pipeline

Real-time e-commerce clickstream pipeline running entirely locally via Docker Compose.

## Architecture

```
Generator → Redpanda → Spark Streaming → MinIO (Parquet data lake)
                                       → PostgreSQL (warehouse)
                                       → Streamlit Dashboard
                                              ↑
                                        dbt (star schema)
```

## Stack

| Component | What |
|-----------|------|
| **Redpanda** | Kafka-compatible message broker |
| **Spark Streaming** | PySpark, local[2] mode, 3 streaming queries |
| **MinIO** | S3-compatible object store for raw Parquet + checkpoints |
| **PostgreSQL** | Warehouse + Airflow metadata |
| **dbt** | Star schema (dim_users, dim_products, fct_page_views, fct_sessions, agg_daily_metrics) |
| **Airflow** | Orchestrates dbt + data quality + retention |
| **Streamlit** | Dashboard with 6 tabs |
| **Data Generator** | Python script simulating realistic e-commerce traffic |

## Quick Start

```bash
git clone <repo-url>
cd clickstream-pipeline
docker compose up -d
```

Services take ~60 seconds to initialize. Data starts flowing immediately.

## URLs

| Service | URL |
|---------|-----|
| Dashboard | http://localhost:8501 |
| dbt Docs | http://localhost:8086 |
| Airflow | http://localhost:8085 (admin/admin) |

## Data Flow

The generator produces ~1000 events/sec with realistic user behavior (Markov chain page transitions, time-of-day patterns, user segments, product catalog). Events flow through Redpanda to Spark, which:

1. Writes raw Parquet to MinIO (bronze layer, partitioned by date)
2. Sessionizes events with 30-min windows
3. Computes per-user ML features (purchase propensity, avg session duration, etc.)
4. Writes aggregated metrics to PostgreSQL

dbt transforms the raw data into a star schema. Airflow runs dbt hourly, quality checks hourly, and data retention every 6 hours (keeps 7 days).

## ML Features

Spark computes real-time user feature vectors into the `user_features` table (incremental upsert, not overwrite). A data scientist can run:

```python
SELECT * FROM user_features WHERE purchase_propensity > 0.5;
```

Sample training script at `scripts/ml_train_sample.py`.

## Seed Historical Data

The pipeline only shows live data by default. To seed 30 days of history:

```bash
uv venv && uv pip install psycopg2-binary
uv run python scripts/seed_history.py
```

## Project Structure

```
docker-compose.yml          # 9 services
data_generator/             # Realistic event producer
spark_streaming/            # PySpark streaming job
airflow/dags/               # dbt, quality, retention DAGs
dbt/models/                 # Star schema (staging → intermediate → marts)
dashboard/                  # Streamlit app
scripts/                    # Seed data + ML training sample
```

## Local Development Reminders

- Use `uv venv` + `uv pip install` for host-side Python
- Data persists in Docker volumes — `docker compose down -v` to reset
- Dashboard file is baked into the image — rebuild after changing `dashboard/app.py`

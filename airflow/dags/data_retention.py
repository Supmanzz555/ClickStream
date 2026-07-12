"""Airflow DAG: Data retention — deletes old data to manage storage."""

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
import psycopg2


DB_CONFIG = {
    "host": os.environ.get("POSTGRES_HOST", "postgres"),
    "port": 5432,
    "dbname": "warehouse",
    "user": os.environ.get("POSTGRES_USER", "postgres"),
    "password": os.environ.get("POSTGRES_PASSWORD", "postgres"),
}

RETENTION_DAYS = 7


default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def delete_old_raw_events():
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()
    cur.execute("""
        DELETE FROM public.raw_events
        WHERE timestamp::timestamp < NOW() - INTERVAL '%s days'
    """, [RETENTION_DAYS])
    deleted = cur.rowcount
    conn.commit()
    cur.close()
    conn.close()
    print(f"Deleted {deleted} raw_events older than {RETENTION_DAYS} days")


def delete_old_sessions():
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()
    cur.execute("""
        DELETE FROM public.sessions
        WHERE session_start < NOW() - INTERVAL '%s days'
    """, [RETENTION_DAYS])
    deleted = cur.rowcount
    conn.commit()
    cur.close()
    conn.close()
    print(f"Deleted {deleted} sessions older than {RETENTION_DAYS} days")


def vacuum_tables():
    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("VACUUM ANALYZE public.raw_events")
    cur.execute("VACUUM ANALYZE public.sessions")
    cur.close()
    conn.close()
    print("VACUUM ANALYZE completed on raw_events and sessions")


with DAG(
    "data_retention",
    default_args=default_args,
    description="Delete old data and vacuum tables",
    schedule_interval=timedelta(hours=6),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["maintenance"],
) as dag:

    delete_raw = PythonOperator(
        task_id="delete_old_raw_events",
        python_callable=delete_old_raw_events,
    )

    delete_sessions = PythonOperator(
        task_id="delete_old_sessions",
        python_callable=delete_old_sessions,
    )

    vacuum = PythonOperator(
        task_id="vacuum_tables",
        python_callable=vacuum_tables,
    )

    [delete_raw, delete_sessions] >> vacuum

"""Airflow DAG: Data quality checks."""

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


default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def check_raw_events():
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()
    checks = []

    cur.execute("SELECT COUNT(*) FROM public.raw_events WHERE bot = true")
    bots = cur.fetchone()[0]
    checks.append(("Bot events count", bots, bots < 100000))

    cur.execute("SELECT COUNT(*) FROM public.raw_events WHERE duration_ms = 0 AND bot = false")
    invalid = cur.fetchone()[0]
    checks.append(("Zero-duration non-bot events", invalid, invalid == 0))

    cur.execute("""
        SELECT COUNT(*) FROM public.raw_events
        WHERE event_id IS NULL OR user_id IS NULL
    """)
    nulls = cur.fetchone()[0]
    checks.append(("Null event_id or user_id", nulls, nulls == 0))

    cur.execute("SELECT COUNT(*) FROM public.raw_events")
    total = cur.fetchone()[0]
    checks.append(("Total raw events", total, total > 0))

    cur.execute("""
        SELECT MAX(ts) FROM (
            SELECT timestamp::timestamp AS ts FROM public.raw_events
        ) t
    """)
    latest = cur.fetchone()[0]
    if latest:
        age = datetime.utcnow() - latest.replace(tzinfo=None)
        fresh = age.total_seconds() < 300
        checks.append(("Data freshness (last 5min)", f"{age.total_seconds():.0f}s old", fresh))
    else:
        checks.append(("Data freshness", "no data", False))

    cur.close()
    conn.close()

    all_pass = True
    for name, value, passed in checks:
        status = "PASS" if passed else "FAIL"
        if not passed:
            all_pass = False
        print(f"  [{status}] {name}: {value}")

    if not all_pass:
        raise ValueError("Some data quality checks failed")

    print(f"\nAll {len(checks)} checks completed")


def check_sessions():
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()

    cur.execute("""
        SELECT COUNT(*) FROM public.sessions
        WHERE session_duration_ms < 0 OR session_duration_ms > 86400000
    """)
    bad_durations = cur.fetchone()[0]
    print(f"  Bad session durations: {bad_durations}")

    cur.execute("""
        SELECT COUNT(*) FROM public.sessions
        WHERE session_start > session_end
    """)
    bad_times = cur.fetchone()[0]
    print(f"  Sessions with start > end: {bad_times}")

    cur.close()
    conn.close()

    if bad_durations > 100 or bad_times > 0:
        raise ValueError("Session quality check failed")


with DAG(
    "data_quality",
    default_args=default_args,
    description="Data quality checks",
    schedule_interval=timedelta(hours=1),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["quality"],
) as dag:

    check_raw = PythonOperator(
        task_id="check_raw_events",
        python_callable=check_raw_events,
    )

    check_sesh = PythonOperator(
        task_id="check_sessions",
        python_callable=check_sessions,
    )

    check_raw >> check_sesh

"""Airflow DAG: orchestrate the user streaming analytics pipeline.

Flow:
    ingest_users  >>  build_silver  >>  build_gold

Each task wraps a plain Python function from the project's modules, so the same
logic is unit-tested and runnable outside Airflow. Tasks have retries with
exponential backoff and structured logging for observability.
"""

from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

# Make the project modules importable when Airflow loads this DAG file.
# (In the container, the repo root is mounted on PYTHONPATH; this is a safety net.)
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from ingestion.ingest import run_ingestion          # noqa: E402
from transformations.silver import build_silver      # noqa: E402
from transformations.gold import build_gold          # noqa: E402

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=5),
}


def _ingest_task(**_context) -> int:
    """Airflow callable: run ingestion, return count of bronze files written."""
    files = run_ingestion()
    return len(files)


def _silver_task(**_context) -> str:
    """Airflow callable: build the silver layer, return the output path."""
    return str(build_silver())


def _gold_task(**_context) -> list[str]:
    """Airflow callable: build the gold layer, return the output paths."""
    outputs = build_gold()
    return [str(p) for p in outputs.values()]


with DAG(
    dag_id="user_streaming_pipeline",
    description="Ingest Random User API -> bronze -> silver -> gold analytics",
    default_args=default_args,
    schedule_interval="*/10 * * * *",  # every 10 minutes (simulated streaming)
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["streaming", "medallion", "portfolio"],
) as dag:

    ingest_users = PythonOperator(
        task_id="ingest_users",
        python_callable=_ingest_task,
    )

    build_silver_task = PythonOperator(
        task_id="build_silver",
        python_callable=_silver_task,
    )

    build_gold_task = PythonOperator(
        task_id="build_gold",
        python_callable=_gold_task,
    )

    # Dependency graph: each step waits for the previous to succeed.
    ingest_users >> build_silver_task >> build_gold_task

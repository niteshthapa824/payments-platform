"""
Airflow DAG to monitor the real-time Spark streaming report generator.

1. Ensure the streaming application is submitted and running on the cluster.
2. Sync streaming CSV outputs from the Spark volume onto the host-mounted reports directory.
"""

from __future__ import annotations

from datetime import datetime, timedelta
import sys

from airflow import DAG
from airflow.operators.python import PythonOperator

# Allow imports from the shared scripts directory.
if "/opt/airflow/scripts" not in sys.path:
    sys.path.insert(0, "/opt/airflow/scripts")

from ensure_report_streaming import ensure_streaming_job  # type: ignore  # noqa: E402
from sync_streaming_reports import copy_streaming_reports  # type: ignore  # noqa: E402


def _ensure_streaming_job() -> None:
    restarted = ensure_streaming_job()
    status = "restarted" if restarted else "already running"
    print(f"Streaming application status: {status}")


def _sync_streaming_reports() -> None:
    copy_streaming_reports()
    print("Streaming reports synced to host-mounted directory.")


with DAG(
    dag_id="streaming_reports_monitor",
    description="Ensures the real-time report generator is running and copies streaming outputs to host storage.",
    start_date=datetime(2025, 1, 1),
    schedule_interval=timedelta(minutes=15),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "payments_platform",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "depends_on_past": False,
        "email_on_failure": False,
    },
    tags=["streaming", "reports"],
) as dag:

    ensure_streaming = PythonOperator(
        task_id="ensure_streaming_job",
        python_callable=_ensure_streaming_job,
    )

    sync_streaming = PythonOperator(
        task_id="sync_streaming_reports",
        python_callable=_sync_streaming_reports,
    )

    ensure_streaming >> sync_streaming

#!/usr/bin/env python3
"""
Utility script to ensure the real-time report generator streaming job
is running on the Spark Standalone cluster. Intended to be invoked
from Airflow.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from typing import Any, Dict
from urllib.error import URLError
from urllib.request import urlopen


APP_NAME = os.getenv("REPORT_STREAM_APP", "PaymentReportGenerator")
SPARK_MASTER_UI = os.getenv("SPARK_MASTER_UI", "http://spark-master:8080/json")
SPARK_SUBMIT = os.getenv("SPARK_SUBMIT_BIN", "/home/airflow/.local/bin/spark-submit")
STREAMING_SCRIPT = os.getenv(
    "REPORT_STREAM_SCRIPT", "/opt/airflow/spark_jobs/streaming/report_generator.py"
)


def _fetch_master_state() -> Dict[str, Any]:
    """Retrieve the Spark master JSON status document."""
    try:
        with urlopen(SPARK_MASTER_UI, timeout=10) as response:
            return json.load(response)
    except URLError as exc:
        raise RuntimeError(f"Unable to reach Spark master at {SPARK_MASTER_UI}") from exc


def _streaming_app_running(state: Dict[str, Any]) -> bool:
    """Return True if the PaymentReportGenerator job is active."""
    for app in state.get("activeapps", []):
        if app.get("name") == APP_NAME:
            return True
    return False


def _submit_streaming_job() -> None:
    """Submit the streaming job to the Spark cluster (client deploy)."""
    command = [
        SPARK_SUBMIT,
        "--master",
        "spark://spark-master:7077",
        "--name",
        APP_NAME,
        "--packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0",
        "--conf",
        "spark.pyspark.python=python3",
        "--conf",
        "spark.pyspark.driver.python=python3",
        STREAMING_SCRIPT,
    ]

    env = os.environ.copy()
    env.setdefault("PYSPARK_PYTHON", "python3")
    env.setdefault("PYSPARK_DRIVER_PYTHON", "python3")

    process = subprocess.Popen(  # noqa: S603  # Managed command execution
        command,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )

    # give the driver a small head start before we check the master state
    time.sleep(5)

    if process.poll() is not None:
        raise RuntimeError("spark-submit terminated prematurely while launching the streaming job.")


def ensure_streaming_job() -> bool:
    """Ensure the streaming job is running; return True if a restart was needed."""
    state = _fetch_master_state()
    if _streaming_app_running(state):
        return False

    _submit_streaming_job()

    # Give the master a short window to register the supervised application.
    for _ in range(10):
        time.sleep(3)
        state = _fetch_master_state()
        if _streaming_app_running(state):
            return True

    raise RuntimeError("Streaming job submission succeeded but application is not ACTIVE after retries.")


def main() -> None:
    restarted = ensure_streaming_job()
    if restarted:
        print(f"Restarted streaming application '{APP_NAME}'.")
    else:
        print(f"Streaming application '{APP_NAME}' already running.")


if __name__ == "__main__":
    try:
        main()
    except Exception as err:  # pylint: disable=broad-except
        print(f"[ensure_report_streaming] ERROR: {err}", file=sys.stderr)
        sys.exit(1)

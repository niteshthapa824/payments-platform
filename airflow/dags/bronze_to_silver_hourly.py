"""
Airflow DAG: Bronze -> Silver hourly processing.

1. Resolve the processing window (defaults to the previous hour).
2. Run the Spark batch job that transforms Bronze data into Silver.
3. Perform a lightweight data quality check.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


def resolve_processing_window(**context):
    """Determine the date to process (UTC previous hour)."""
    execution_date = context["logical_date"]
    target = execution_date - timedelta(hours=1)
    process_date = target.strftime("%Y-%m-%d")
    context["ti"].xcom_push(key="process_date", value=process_date)
    return process_date


with DAG(
    dag_id="bronze_to_silver_hourly",
    description="Transforms Bronze data into Silver zone every hour.",
    start_date=datetime(2025, 1, 1),
    schedule_interval=timedelta(hours=1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "payments_platform",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "depends_on_past": False,
        "email_on_failure": False,
    },
    tags=["bronze", "silver", "payments"],
) as dag:

    compute_window = PythonOperator(
        task_id="resolve_processing_window",
        python_callable=resolve_processing_window,
    )

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver_job",
        env={
            "PYSPARK_PYTHON": "python3",
            "PYSPARK_DRIVER_PYTHON": "python3",
        },
        bash_command=(
            "/home/airflow/.local/bin/spark-submit "
            "--master local[*] "
            "--conf spark.pyspark.python=/usr/local/bin/python3 "
            "--conf spark.pyspark.driver.python=/usr/local/bin/python3 "
            "--conf spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version=2 "
            "--conf spark.sql.session.timeZone=UTC "
            "/opt/airflow/spark_jobs/batch/silver_processor.py "
            "--date {{ ti.xcom_pull(task_ids='resolve_processing_window', key='process_date') }}"
        ),
    )

    data_quality = BashOperator(
        task_id="silver_basic_quality_check",
        bash_command=(
            "python - <<'PY'\n"
            "import glob\n"
            "import os\n"
            "process_date = '{{ ti.xcom_pull(task_ids=\"resolve_processing_window\", key=\"process_date\") }}'\n"
            "base_path = os.getenv('SILVER_PATH', '/opt/spark/work/silver/payments/transactions')\n"
            "path = os.path.join(base_path, f'processing_date={process_date}')\n"
            "if not os.path.exists(path):\n"
            "    raise SystemExit(f'Silver path not found: {path}')\n"
            "files = glob.glob(os.path.join(path, '*.parquet'))\n"
            "if not files:\n"
            "    raise SystemExit(f'No parquet files produced at {path}')\n"
            "print(f'Silver data quality check passed for {process_date}: {len(files)} parquet files present.')\n"
            "PY"
        ),
    )

    compute_window >> bronze_to_silver >> data_quality

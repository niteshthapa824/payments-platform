"""
Airflow DAG: Daily Silver -> Gold orchestration.

1. Compute processing date (previous day).
2. Load Silver data into Postgres staging via Spark batch job.
3. Run dbt models and tests to build the star schema.
4. Generate settlement and fraud reports.
5. Archive the CSV outputs for external consumption.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator


def resolve_processing_date(**kwargs):
    execution_date = kwargs["logical_date"]
    target_date = (execution_date - timedelta(days=1)).strftime("%Y-%m-%d")
    kwargs["ti"].xcom_push(key="process_date", value=target_date)
    return target_date


with DAG(
    dag_id="gold_layer_daily",
    description="Loads Silver data into Gold warehouse and produces daily reports.",
    start_date=datetime(2025, 1, 1),
    schedule_interval=timedelta(days=1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "payments_platform",
        "retries": 1,
        "retry_delay": timedelta(minutes=10),
        "depends_on_past": False,
        "email_on_failure": False,
    },
    tags=["gold", "dbt", "reports"],
) as dag:

    compute_date = PythonOperator(
        task_id="resolve_processing_date",
        python_callable=resolve_processing_date,
    )

    load_gold_stage = BashOperator(
        task_id="load_silver_into_postgres",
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
            "/opt/airflow/spark_jobs/batch/gold_loader.py "
            "--date {{ ti.xcom_pull(task_ids='resolve_processing_date', key='process_date') }}"
        ),
    )

    run_dbt_models = BashOperator(
        task_id="dbt_run",
        bash_command="cd /opt/dbt_project && export DBT_LOG_PATH=/tmp/dbt_logs && mkdir -p \"$DBT_LOG_PATH\" /tmp/dbt_target && dbt run --target dev --target-path /tmp/dbt_target",
    )

    run_dbt_tests = BashOperator(
        task_id="dbt_test",
        bash_command="cd /opt/dbt_project && export DBT_LOG_PATH=/tmp/dbt_logs && mkdir -p \"$DBT_LOG_PATH\" /tmp/dbt_target && dbt test --target dev --target-path /tmp/dbt_target",
    )

    generate_settlement = BashOperator(
        task_id="generate_settlement_report",
        bash_command=(
            "python /opt/airflow/scripts/generate_reports.py settlement "
            "{{ ti.xcom_pull(task_ids='resolve_processing_date', key='process_date') }}"
        ),
    )

    generate_fraud = BashOperator(
        task_id="generate_fraud_report",
        bash_command=(
            "python /opt/airflow/scripts/generate_reports.py fraud "
            "{{ ti.xcom_pull(task_ids='resolve_processing_date', key='process_date') }}"
        ),
    )

    archive_reports = BashOperator(
        task_id="archive_reports",
        bash_command=(
            "TARGET_DIR=/opt/airflow/reports/{{ ti.xcom_pull(task_ids='resolve_processing_date', key='process_date') }} && "
            "mkdir -p \"$TARGET_DIR\" && "
            "for report in settlement fraud; do "
            "  SRC=/tmp/${report}_report_{{ ti.xcom_pull(task_ids='resolve_processing_date', key='process_date') }}.csv; "
            "  if [ -f \"$SRC\" ]; then mv \"$SRC\" \"$TARGET_DIR\"/; else echo \"Skipping missing $SRC\"; fi; "
            "done"
        ),
    )

    compute_date >> load_gold_stage >> run_dbt_models >> run_dbt_tests
    run_dbt_tests >> [generate_settlement, generate_fraud] >> archive_reports

"""Monthly NYC taxi pipeline: download -> bronze_to_silver (Spark) -> dbt build -> quality checks -> notify.

Every task is keyed on the run's data interval start, so each run handles exactly one month and
`airflow dags backfill` works. All steps are idempotent, so re-running a month is safe.
"""
import json
import logging
import os
import urllib.request
from datetime import datetime, timedelta

import docker
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

log = logging.getLogger(__name__)
YEAR = "{{ data_interval_start.year }}"
MONTH = "{{ data_interval_start.month }}"
PKGS = ("io.delta:delta-spark_2.12:3.2.1,org.apache.hadoop:hadoop-aws:3.3.4,"
        "com.amazonaws:aws-java-sdk-bundle:1.12.262")


def notify_failure(context):
    ti = context["task_instance"]
    msg = f"Airflow task failed: {ti.dag_id}.{ti.task_id} (run {context['run_id']}, try {ti.try_number})"
    log.error(msg)
    hook = os.environ.get("SLACK_WEBHOOK_URL")
    if hook:
        req = urllib.request.Request(hook, data=json.dumps({"text": msg}).encode(),
                                     headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=10)


def run_bronze_to_silver(year, month):
    client = docker.from_env()
    master = client.containers.list(filters={"label": "com.docker.compose.service=spark-master"})[0]
    master.exec_run("chmod -R 777 /tmp/ivy", user="root")  # Ivy cache volume is root-owned
    cmd = (f"/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/ivy "
           f"--conf spark.executor.memory=3g --conf spark.driver.memory=1g --packages {PKGS} "
           f"/opt/jobs/bronze_to_silver.py --year {year} --month {month}")
    code, out = master.exec_run(cmd)
    text = out.decode(errors="replace")
    result = [l for l in text.splitlines() if l.startswith("RESULT")]
    print("\n".join(result) or text[-3000:])
    if code != 0 or not result or "balanced=True" not in result[-1]:
        raise RuntimeError(f"bronze_to_silver failed (exit {code})")


default_args = {
    "owner": "data-eng",
    "retries": 1,
    "on_failure_callback": notify_failure,
}

with DAG(
    dag_id="taxi_pipeline",
    description="Monthly NYC Yellow taxi lakehouse load",
    start_date=datetime(2022, 1, 1),
    schedule="@monthly",
    catchup=False,           # use `airflow dags backfill` for historical ranges
    max_active_runs=1,       # runs share one Spark cluster and one DuckDB file
    default_args=default_args,
    tags=["taxi", "lakehouse"],
) as dag:
    download = BashOperator(
        task_id="download",
        bash_command=f"python /opt/airflow/ingestion/download.py --dataset yellow --year {YEAR} --month {MONTH} --zones",
        env={"S3_ENDPOINT_LOCAL": "http://minio:9000", "INGESTION_LOG_DB": "/opt/airflow/data/ingestion_log.db",
             "MINIO_ROOT_USER": os.environ.get("MINIO_ROOT_USER", "minioadmin"),
             "MINIO_ROOT_PASSWORD": os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123"), "PATH": os.environ["PATH"]},
        retries=3,
        retry_delay=timedelta(seconds=30),
        retry_exponential_backoff=True,
        max_retry_delay=timedelta(minutes=10),
    )

    bronze_to_silver = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=run_bronze_to_silver,
        op_kwargs={"year": YEAR, "month": MONTH},
        execution_timeout=timedelta(hours=1),
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command="cd /opt/airflow/dbt && /home/airflow/dbt-venv/bin/dbt build --profiles-dir .",
        env={"DBT_DUCKDB_PATH": "/opt/airflow/data/warehouse.duckdb", "DBT_DUCKDB_MEMORY": "3GB", "DBT_THREADS": "2", "S3_ENDPOINT_DUCKDB": "minio:9000",
             "MINIO_ROOT_USER": os.environ.get("MINIO_ROOT_USER", "minioadmin"),
             "MINIO_ROOT_PASSWORD": os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123"),
             "HOME": "/home/airflow", "PATH": os.environ["PATH"]},
        execution_timeout=timedelta(hours=1),
    )

    quality = BashOperator(
        task_id="quality_checks",
        bash_command=f"/home/airflow/dbt-venv/bin/python /opt/airflow/scripts/quality_check.py {YEAR} {MONTH}",
    )

    notify = PythonOperator(
        task_id="notify",
        python_callable=lambda ds=None, **_: log.info("taxi_pipeline succeeded for %s", ds),
    )

    download >> bronze_to_silver >> dbt_build >> quality >> notify

FROM apache/airflow:2.10.4-python3.11
# dbt lives in its own venv so its dependencies can't clash with Airflow's pinned ones.
RUN python -m venv /home/airflow/dbt-venv \
 && /home/airflow/dbt-venv/bin/pip install --no-cache-dir dbt-duckdb==1.9.1 \
 && pip install --no-cache-dir docker==7.1.0

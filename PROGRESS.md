# Taxi Lakehouse: Work Done So Far

Status as of 2026-12-18. Phases 0–3 are committed. Phase 4 (Airflow) is written but not yet committed. Phases 5–6 are not started.

Architecture: NYC Yellow Taxi data flows through a medallion lakehouse on MinIO (S3-compatible). Python ingestion loads bronze. Spark with Delta Lake builds silver. dbt on DuckDB builds the gold star schema. Airflow orchestrates the whole thing.

## Phase summary

| Phase | Scope | Status |
|---|---|---|
| 0 | Docker stack, env, Makefile | Committed (`cca6e77`) |
| 1 | Ingestion to bronze | Committed (`cca6e77`) |
| 2 | Spark bronze → silver, with tests | Committed (`cca6e77`) |
| 3 | dbt star schema, incremental fact, aggregates, tests | Committed (`40ecee9`) |
| 4 | Airflow orchestration | Written, **uncommitted** |
| 5 | Performance and benchmarks | Not started |
| 6 | Cloud, CI/CD, dashboard | Not started |

## Phase 0: Infrastructure
- [docker-compose.yml](docker-compose.yml) runs these services:
  - MinIO with buckets `bronze`, `silver` and `gold`. The API is on port 9000 and the console on 9001.
  - Spark master and worker. Versions are pinned: Spark 3.5.x with delta-spark 3.2.1.
  - Postgres as the Airflow metadata store.
  - Airflow init, webserver and scheduler, using LocalExecutor.
- [.env.example](.env.example), [.gitignore](.gitignore), [requirements.txt](requirements.txt).
- [Makefile](Makefile) targets: `up`, `down`, `logs`, `ps`, `setup`, `bronze-2023`, `silver`, `test`, `dbt-build`.
- Empty placeholders for `dashboards/` and `infra/terraform/`, which belong to Phase 6.
- [Lakehouse_Pipeline_Build_Guide.md](Lakehouse_Pipeline_Build_Guide.md) is the plan and phase checklist.

## Phase 1: Ingestion (bronze)
- [ingestion/download.py](ingestion/download.py) downloads monthly Yellow Taxi parquet files and the zone lookup, and uploads them to the MinIO `bronze` bucket.
- It takes `--dataset`, `--year`, `--month` and `--zones`.
- It records each load in an ingestion log (SQLite, path set by `INGESTION_LOG_DB`).
- `make bronze-2023` loads all of 2023.

## Phase 2: Spark bronze → silver
- [spark_jobs/bronze_to_silver.py](spark_jobs/bronze_to_silver.py) is the Spark job. It takes `--year` and `--month` and writes a Delta table in silver.
- It ends with a `RESULT ... balanced=True` line, a row-count reconciliation that Airflow checks.
- [spark_jobs/utils/schema.py](spark_jobs/utils/schema.py) holds the explicit schema.
- [spark_jobs/utils/clean.py](spark_jobs/utils/clean.py) holds the cleaning rules.
- [spark_jobs/backfill_silver.sh](spark_jobs/backfill_silver.sh) runs a multi-month backfill.
- Unit tests are in [tests/test_clean.py](tests/test_clean.py), run via [tests/run_tests.sh](tests/run_tests.sh) (`make test`).
- Run a month with `make silver Y=2023 M=1`.

## Phase 3: dbt (gold, DuckDB)
Config is in [dbt/dbt_project.yml](dbt/dbt_project.yml) and [dbt/profiles.yml](dbt/profiles.yml). The profile uses DuckDB with the `httpfs` and `delta` extensions and reads silver Delta tables straight from MinIO. It writes `data/warehouse.duckdb`.

| Layer | Models |
|---|---|
| Staging | `stg_trips`, `stg_zones` |
| Dimensions | `dim_date`, `dim_zone`, `dim_payment_type` |
| Fact | `fact_trips` (incremental) |
| Aggregates | `agg_hourly_demand`, `agg_daily_zone` |

- Schema tests are in [dbt/models/marts/schema.yml](dbt/models/marts/schema.yml).
- The singular test [dbt/tests/assert_fare_non_negative.sql](dbt/tests/assert_fare_non_negative.sql) checks for negative fares.
- Run it with `make dbt-build`.

## Phase 4: Airflow orchestration (uncommitted)
**New files**
- [airflow/Dockerfile](airflow/Dockerfile) extends `apache/airflow:2.10.4-python3.11`. It puts dbt-duckdb 1.9.1 in an isolated venv (`/home/airflow/dbt-venv`) so it can't clash with Airflow's pinned dependencies. It also installs the `docker` SDK.
- [airflow/dags/taxi_pipeline.py](airflow/dags/taxi_pipeline.py) is the `taxi_pipeline` DAG:
  - It runs `@monthly` with `max_active_runs=1`, because the runs share one Spark cluster and one DuckDB file. Backfills go through `airflow dags backfill`, not `catchup`.
  - Every task is keyed on `data_interval_start`, and all steps are idempotent, so re-running a month is safe.
  - The flow is `download >> bronze_to_silver >> dbt_build >> quality_checks >> notify`.
  - `download` retries 3 times with exponential backoff.
  - `bronze_to_silver` uses the Docker socket to `exec` spark-submit in the Spark master container. It fails unless the job reports `balanced=True`.
  - `dbt_build` runs inside the venv with lower memory (3GB) and fewer threads (2).
  - `notify_failure` is a failure callback. It logs the failure and posts to Slack if `SLACK_WEBHOOK_URL` is set.
- [airflow/scripts/quality_check.py](airflow/scripts/quality_check.py) runs post-load checks and fails the run if any of them fail:
  - the month has rows;
  - the row count is at least 50% of the previous month;
  - there are no negative fares.

**Modified files**
- [docker-compose.yml](docker-compose.yml): Airflow now builds from `./airflow` and mounts `scripts`, `dbt`, `data` and the Docker socket.
- [dbt/profiles.yml](dbt/profiles.yml): thread count and DuckDB memory limit now come from env vars (`DBT_THREADS`, `DBT_DUCKDB_MEMORY`), so Airflow can use smaller limits.

## Remaining work
- Verify the DAG end to end (build the image, trigger a run, test a backfill).
- Commit Phase 4.
- Phase 5: benchmarks, such as partitioning, compaction and Z-order.
- Phase 6: Terraform in `infra/terraform/`, CI/CD, a dashboard in `dashboards/`, and the README checklist.
- The `docs/` folder is empty.

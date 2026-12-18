# NYC Taxi Lakehouse Pipeline: Build Guide

A batch data pipeline that ingests several years of NYC taxi trip data into a bronze/silver/gold lakehouse, transforms it with Spark and dbt, schedules it with Airflow, tests data quality, and deploys with Terraform and CI.

**Goal:** a GitHub project that shows Spark, Airflow, dbt, a lakehouse table format, cloud storage, data quality and CI/CD, with real numbers you can put on your resume.

**Time:** about 3 weekends (6 phases). Phases 1 to 4 alone already make a solid project.

---

## 1. Architecture

```
NYC TLC Parquet files (monthly)
        │  Airflow DAG: download + land raw files
        ▼
BRONZE  (raw Parquet, partitioned by year/month)      MinIO locally, S3 in cloud
        │  PySpark: clean, cast types, fix schema drift, dedupe
        ▼
SILVER  (Delta Lake tables, partitioned by pickup date)
        │  dbt: dimensional models + tests
        ▼
GOLD    (fact_trips, dim_zone, dim_date, daily/zone aggregates)
        │
        ▼
Analytics: DuckDB / Snowflake  →  dashboard (Superset, Metabase or Streamlit)
```

Everything runs locally in Docker first. The cloud version (Phase 6) swaps MinIO for S3.

---

## 2. Tech stack

| Layer | Tool | Why |
|---|---|---|
| Storage | MinIO (local), AWS S3 (cloud) | S3-compatible object storage |
| Table format | Delta Lake (or Apache Iceberg) | ACID tables, time travel, schema enforcement |
| Processing | PySpark | Large-scale batch transforms |
| Transformation | dbt (dbt-duckdb by default, dbt-snowflake optional) | SQL models, tests, docs, lineage |
| Orchestration | Apache Airflow | Scheduling, retries, backfills |
| Data quality | dbt tests + Great Expectations or Soda (optional) | Freshness, nulls, ranges, uniqueness |
| Infra | Docker Compose, Terraform | Reproducible local and cloud setup |
| CI/CD | GitHub Actions | Lint, unit tests, dbt build on each PR |
| Dashboard | Metabase, Superset or Streamlit | Show the gold layer |

Pin every version in `requirements.txt` and `docker-compose.yml`. Spark and Delta Lake versions must be compatible, so check the Delta Lake compatibility table before you pick them.

---

## 3. Data

- **Source:** NYC TLC Trip Record Data: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- **Files:** monthly Parquet files for Yellow taxi (start here), then Green taxi and For-Hire Vehicle (FHV/HVFHV) if you want more volume.
- **Lookup table:** Taxi Zone Lookup CSV (zone ID → borough and zone name), linked on the same page.
- **Size:** recent Yellow taxi months have a few million rows each; HVFHV months are much larger. Several years across datasets gets you into hundreds of millions of rows. **Record your actual row counts and GB**; those are your resume numbers.

**Known quirks (handling these is good interview material):**
- Column names and types change between years (for example `airport_fee` vs `Airport_fee`, integer vs double columns).
- Some rows have negative fares, zero distances, pickup after dropoff, or dates outside the file's month.
- Duplicate rows exist.

---

## 4. Repo structure

```
nyc-taxi-lakehouse/
├── README.md
├── docker-compose.yml
├── .env.example                 # never commit real secrets
├── Makefile                     # make up, make ingest, make test ...
├── airflow/
│   └── dags/
│       └── taxi_pipeline.py
├── ingestion/
│   └── download.py              # fetch monthly files to bronze
├── spark_jobs/
│   ├── bronze_to_silver.py
│   └── utils/schema.py          # canonical schema + drift handling
├── dbt/
│   ├── dbt_project.yml
│   ├── models/
│   │   ├── staging/stg_trips.sql
│   │   ├── marts/fact_trips.sql
│   │   ├── marts/dim_zone.sql
│   │   ├── marts/dim_date.sql
│   │   └── marts/agg_daily_zone.sql
│   └── tests/
├── tests/                       # pytest for Spark transforms
├── infra/terraform/             # S3 buckets, IAM (Phase 6)
├── dashboards/
├── docs/
│   ├── architecture.png
│   └── benchmarks.md
└── .github/workflows/ci.yml
```

---

## 5. Build phases

### Phase 0: Setup (half a day)
- [ ] Create the GitHub repo and a project board with one issue per phase.
- [ ] Install Docker, Python 3.11+, Java 17 (for Spark), and the AWS CLI.
- [ ] Write `docker-compose.yml` with: MinIO, Spark (master + 1–2 workers), Airflow (webserver, scheduler, Postgres metadata DB).
- [ ] Create MinIO buckets: `bronze`, `silver`, `gold`.
- [ ] `make up` brings everything up; confirm the MinIO console and Airflow UI load.

### Phase 1: Ingestion to bronze (1 day)
- [ ] `download.py --dataset yellow --year 2023 --month 1` downloads one month and uploads it to `s3a://bronze/yellow/year=2023/month=01/`.
- [ ] Make it **idempotent**: re-running the same month overwrites, never duplicates.
- [ ] Skip files that already exist (check by size or checksum).
- [ ] Load the zone lookup CSV to bronze.
- [ ] Log rows and bytes per file to a small `ingestion_log` table.

**Done when:** 12 months of Yellow taxi data are in bronze and re-running doesn't change anything.

### Phase 2: Spark bronze → silver (2 days)
- [ ] Define one canonical schema in `schema.py`. Map old column names and cast types to it (schema drift handling).
- [ ] Cleaning rules, each one counted:
  - drop rows with pickup after dropoff, or trip duration over a set limit
  - drop negative fares and totals
  - drop trips outside the file's month
  - drop exact duplicates
- [ ] Add derived columns: `trip_duration_min`, `pickup_date`, `pickup_hour`, `speed_mph`.
- [ ] Write a Delta table partitioned by `pickup_date` (or by year/month if the partitions get too small).
- [ ] Write a **quarantine table** for rejected rows with the reason they were rejected. This beats silently dropping them.
- [ ] pytest unit tests for the cleaning functions on small hand-built DataFrames.

**Done when:** silver row counts plus quarantine counts equal bronze counts, for every month.

### Phase 3: dbt models (2 days)
- [ ] `stg_trips`: light renames over silver. DuckDB can read Delta tables from S3/MinIO with its delta extension.
- [ ] Star schema:
  - `fact_trips` (one row per trip, grain documented)
  - `dim_zone`, `dim_date`, `dim_payment_type`
- [ ] Aggregates: `agg_daily_zone` (trips, revenue, average fare, average duration per zone per day), `agg_hourly_demand`.
- [ ] Use at least one **incremental model** (`materialized='incremental'`) so new months don't rebuild everything.
- [ ] dbt tests: `not_null`, `unique`, `relationships` (fact → dims), `accepted_values` (payment type), plus a custom test that `fare_amount >= 0`.
- [ ] `dbt docs generate` and save a lineage screenshot for the README.

**Done when:** `dbt build` passes all tests on the full dataset.

### Phase 4: Airflow orchestration (1–2 days)
- [ ] One DAG, scheduled monthly: `download → bronze_to_silver (Spark) → dbt build → data quality checks → notify`.
- [ ] Parameterize by month using the run's logical date so **backfills** work: `airflow dags backfill -s 2022-01-01 -e 2023-12-31 taxi_pipeline`.
- [ ] Retries with backoff on the download task.
- [ ] A failure callback (log, Slack webhook or email).
- [ ] A freshness or volume check that fails the run if a month has, say, under 50% of the previous month's rows.

**Done when:** a backfill of 2–3 years runs end to end without manual steps.

### Phase 5: Performance and benchmarks (1 day)
This phase gives you the numbers recruiters remember. Record everything in `docs/benchmarks.md`.
- [ ] Total rows and GB processed (bronze and silver).
- [ ] Runtime of `bronze_to_silver` for one month and for the full backfill.
- [ ] Before and after for at least two tuning changes, for example:
  - partitioning silver by date vs no partitioning, on a query filtered by date
  - `OPTIMIZE` / Z-order (or compaction) vs many small files
  - tuning `spark.sql.shuffle.partitions`
- [ ] Machine specs, so the numbers mean something.

### Phase 6: Cloud, CI/CD and dashboard (2 days)
- [ ] **Terraform:** S3 buckets (bronze/silver/gold) with versioning and lifecycle rules, plus an IAM role with least privilege.
- [ ] Point the pipeline at S3 with an environment variable; the same code runs locally and in the cloud.
- [ ] Optional: load gold tables into a free **Snowflake** trial or **Databricks** Free Edition with `dbt-snowflake` / `dbt-databricks`. These two tools appear in a large share of data engineering postings.
- [ ] **GitHub Actions** on each pull request:
  - `ruff` (lint) + `pytest`
  - `dbt build` against a small sample dataset (1 month, or a few thousand rows)
  - `terraform fmt -check` and `terraform validate`
- [ ] Dashboard on the gold layer: busiest zones, revenue by hour, tip rate by payment type, trips over time.

---

## 6. Cost guardrails

- Build and test everything locally first. Only Phase 6 touches the cloud.
- Set an **AWS Budget alert** (for example $5) before creating anything.
- Use S3 lifecycle rules, and `terraform destroy` when you finish a session.
- Don't leave Databricks or EMR clusters running; set auto-termination.
- Never commit keys. Use `.env` (git-ignored) and GitHub Actions secrets.

---

## 7. README checklist

Your README is what recruiters actually see. Include:
- [ ] One-paragraph summary and the architecture diagram
- [ ] Tech stack badges or a short list
- [ ] Quickstart: `git clone`, `cp .env.example .env`, `make up`, `make backfill`
- [ ] Data scale table: months, rows, GB
- [ ] Data quality results: rows quarantined per rule
- [ ] Benchmarks table (before/after)
- [ ] dbt lineage screenshot and dashboard screenshot
- [ ] "Design decisions" section: why Delta, why incremental models, how schema drift is handled
- [ ] "What I'd do next" (streaming ingestion with Kafka, CDC, Great Expectations)

---

## 8. Interview prep: questions to be ready for

- How do you make the pipeline idempotent? What happens if a task fails halfway?
- How do backfills work, and how do you avoid duplicate data?
- Why partition by date? What goes wrong with too many small files?
- What's the grain of `fact_trips`? Why a star schema?
- How do incremental dbt models decide which rows are new?
- How did you handle the schema changing between years?
- What does Delta Lake give you over plain Parquet?
- How would you turn this into a streaming pipeline?

---

## 9. Resume bullets (fill in with your real numbers)

Only use numbers you measured. Send them to me when you finish and I'll polish these.

> **NYC Taxi Lakehouse Pipeline** — *PySpark, Delta Lake, dbt, Airflow, AWS S3, Terraform, Docker, GitHub Actions*
> - Built a bronze/silver/gold lakehouse processing **[X]M rows ([Y] GB)** of NYC taxi data, with PySpark jobs that handle schema drift across [N] years and quarantine **[Z]%** of invalid records by rule.
> - Modeled a star schema in **dbt** with incremental models and **[N] data-quality tests**, orchestrated monthly runs and **[N]-month backfills** in **Airflow** with retries and volume checks.
> - Cut query time on date-filtered queries by **[X]%** through partitioning and file compaction; deployed S3 infrastructure with **Terraform** and CI (lint, unit tests, dbt build) with **GitHub Actions**.

---

## 10. Milestone tracker

| Phase | What | Target | Done |
|---|---|---|---|
| 0 | Docker setup | Day 1 | ☐ |
| 1 | Ingestion to bronze | Day 2 | ☐ |
| 2 | Spark → silver + tests | Days 3–4 | ☐ |
| 3 | dbt gold models + tests | Days 5–6 | ☐ |
| 4 | Airflow DAG + backfill | Days 7–8 | ☐ |
| 5 | Benchmarks | Day 9 | ☐ |
| 6 | Cloud, CI, dashboard | Days 10–11 | ☐ |

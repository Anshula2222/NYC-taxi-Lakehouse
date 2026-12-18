"""Land NYC TLC monthly Parquet files (and the zone lookup) in the bronze bucket.

Idempotent: object key is deterministic, and a month is skipped when the object
already exists with the same size as the source file. Every run is logged to a
small SQLite `ingestion_log` table.
"""
import argparse
import os
import sqlite3
import tempfile
import time
from datetime import datetime, timezone

import boto3
import requests
from botocore.client import Config
from botocore.exceptions import ClientError

BASE = "https://d37ci6vzurychx.cloudfront.net"
DATASETS = {"yellow": "yellow_tripdata", "green": "green_tripdata", "fhv": "fhv_tripdata", "fhvhv": "fhvhv_tripdata"}
BUCKET = "bronze"
LOG_DB = os.environ.get("INGESTION_LOG_DB", "data/ingestion_log.db")


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("S3_ENDPOINT_LOCAL", "http://localhost:9000"),
        aws_access_key_id=os.environ.get("MINIO_ROOT_USER", "minioadmin"),
        aws_secret_access_key=os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123"),
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def log(row):
    os.makedirs(os.path.dirname(LOG_DB), exist_ok=True)
    with sqlite3.connect(LOG_DB) as db:
        db.execute(
            "CREATE TABLE IF NOT EXISTS ingestion_log (ts TEXT, dataset TEXT, year INT, month INT, "
            "key TEXT, bytes INT, rows INT, status TEXT, seconds REAL)"
        )
        db.execute("INSERT INTO ingestion_log VALUES (?,?,?,?,?,?,?,?,?)", row)


def existing_size(s3, key):
    try:
        return s3.head_object(Bucket=BUCKET, Key=key)["ContentLength"]
    except ClientError as e:
        if e.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return None
        raise


def parquet_rows(path):
    try:
        import pyarrow.parquet as pq
        return pq.ParquetFile(path).metadata.num_rows
    except ImportError:
        return -1


def ingest_month(s3, dataset, year, month):
    t0 = time.time()
    name = f"{DATASETS[dataset]}_{year}-{month:02d}.parquet"
    key = f"{dataset}/year={year}/month={month:02d}/{name}"
    url = f"{BASE}/trip-data/{name}"
    head = requests.head(url, timeout=30)
    if head.status_code != 200:
        raise RuntimeError(f"{url} -> HTTP {head.status_code}")
    src_size = int(head.headers["Content-Length"])
    if existing_size(s3, key) == src_size:
        print(f"skip   {key} ({src_size} bytes already present)")
        log((datetime.now(timezone.utc).isoformat(), dataset, year, month, key, src_size, None, "skipped", time.time() - t0))
        return
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, name)
        with requests.get(url, stream=True, timeout=60) as r:
            r.raise_for_status()
            with open(path, "wb") as f:
                for chunk in r.iter_content(1 << 20):
                    f.write(chunk)
        size = os.path.getsize(path)
        if size != src_size:
            raise RuntimeError(f"size mismatch for {name}: {size} != {src_size}")
        rows = parquet_rows(path)
        s3.upload_file(path, BUCKET, key)  # same key => overwrite, never duplicate
    print(f"loaded {key} ({size} bytes, {rows} rows)")
    log((datetime.now(timezone.utc).isoformat(), dataset, year, month, key, size, rows, "loaded", time.time() - t0))


def ingest_zones(s3):
    key = "reference/taxi_zone_lookup/taxi_zone_lookup.csv"
    body = requests.get(f"{BASE}/misc/taxi_zone_lookup.csv", timeout=30)
    body.raise_for_status()
    if existing_size(s3, key) == len(body.content):
        print(f"skip   {key}")
        return
    s3.put_object(Bucket=BUCKET, Key=key, Body=body.content)
    print(f"loaded {key} ({len(body.content)} bytes)")
    log((datetime.now(timezone.utc).isoformat(), "zones", 0, 0, key, len(body.content), None, "loaded", 0.0))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--dataset", choices=DATASETS, default="yellow")
    p.add_argument("--year", type=int, required=True)
    p.add_argument("--month", type=int, help="1-12; omit for the whole year")
    p.add_argument("--zones", action="store_true", help="also load the zone lookup CSV")
    a = p.parse_args()
    s3 = s3_client()
    if a.zones:
        ingest_zones(s3)
    for m in [a.month] if a.month else range(1, 13):
        ingest_month(s3, a.dataset, a.year, m)


if __name__ == "__main__":
    main()

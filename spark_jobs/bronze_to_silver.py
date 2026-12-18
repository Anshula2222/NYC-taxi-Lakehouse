"""Bronze -> silver for one month. Idempotent: re-running a month replaces just that month.

spark-submit ... bronze_to_silver.py --dataset yellow --year 2023 --month 1
"""
import argparse
import calendar
import os
import time
from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from utils.clean import add_derived, add_reject_reason
from utils.schema import conform


def build_spark():
    ep = os.environ.get("S3_ENDPOINT", "http://minio:9000")
    return (SparkSession.builder.appName("bronze_to_silver")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.hadoop.fs.s3a.endpoint", ep)
            .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


def run(spark, dataset, year, month):
    t0 = time.time()
    src = f"s3a://bronze/{dataset}/year={year}/month={month:02d}/"
    raw = spark.read.parquet(src)
    bronze_rows = raw.count()
    df = add_reject_reason(conform(raw), year, month).cache()

    first = date(year, month, 1)
    last = date(year, month, calendar.monthrange(year, month)[1])
    clean = add_derived(df.filter(F.col("reject_reason").isNull()).drop("reject_reason"))
    (clean.write.format("delta").mode("overwrite")
        .option("replaceWhere", f"pickup_date >= '{first}' AND pickup_date <= '{last}'")
        .partitionBy("pickup_date").save(f"s3a://silver/{dataset}/trips"))

    rejected = (df.filter(F.col("reject_reason").isNotNull())
                  .withColumn("src_year", F.lit(year)).withColumn("src_month", F.lit(month)))
    (rejected.write.format("delta").mode("overwrite")
        .option("replaceWhere", f"src_year = {year} AND src_month = {month}")
        .partitionBy("src_year", "src_month").save(f"s3a://silver/{dataset}/quarantine"))

    # verify from what was actually written, not from the in-memory frames
    silver_rows = (spark.read.format("delta").load(f"s3a://silver/{dataset}/trips")
                   .filter((F.col("pickup_date") >= str(first)) & (F.col("pickup_date") <= str(last))).count())
    q = (spark.read.format("delta").load(f"s3a://silver/{dataset}/quarantine")
         .filter((F.col("src_year") == year) & (F.col("src_month") == month)))
    by_reason = {r["reject_reason"]: r["count"] for r in q.groupBy("reject_reason").count().collect()}
    q_rows = sum(by_reason.values())
    ok = silver_rows + q_rows == bronze_rows
    print(f"RESULT {dataset} {year}-{month:02d} bronze={bronze_rows} silver={silver_rows} "
          f"quarantine={q_rows} reasons={by_reason} balanced={ok} seconds={time.time()-t0:.1f}")
    df.unpersist()
    if not ok:
        raise SystemExit(f"row count mismatch for {year}-{month:02d}")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--dataset", default="yellow")
    p.add_argument("--year", type=int, required=True)
    p.add_argument("--month", type=int, required=True)
    a = p.parse_args()
    run(build_spark(), a.dataset, a.year, a.month)

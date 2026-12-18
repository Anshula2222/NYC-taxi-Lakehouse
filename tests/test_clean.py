import sys
from datetime import datetime as dt
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "spark_jobs"), str(ROOT / "jobs")]  # repo layout, or docker mount at /opt/jobs
from pyspark.sql import SparkSession  # noqa: E402

from utils.clean import add_derived, add_reject_reason  # noqa: E402
from utils.schema import CANONICAL, conform  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    s = SparkSession.builder.master("local[1]").config("spark.sql.session.timeZone", "UTC") \
        .config("spark.ui.enabled", "false").getOrCreate()
    yield s
    s.stop()


def row(pickup, dropoff, fare=10.0, total=12.0):
    return (1, pickup, dropoff, 1, 1.0, 1, "N", 1, 2, 1, fare, 0.0, 0.5, 0.0, 0.0, 0.3, total, 0.0, 0.0)


def frame(spark, rows):
    return spark.createDataFrame(rows, CANONICAL)


def reasons(df):
    return [r["reject_reason"] for r in df.orderBy("pickup_ts", "fare_amount").collect()]


def test_clean_row_passes(spark):
    df = frame(spark, [row(dt(2023, 1, 5, 10), dt(2023, 1, 5, 10, 20))])
    assert reasons(add_reject_reason(df, 2023, 1)) == [None]


@pytest.mark.parametrize("r,expected", [
    (row(dt(2023, 1, 5, 10, 30), dt(2023, 1, 5, 10)), "pickup_after_dropoff"),
    (row(dt(2023, 1, 5, 10), dt(2023, 1, 7, 10)), "duration_too_long"),
    (row(dt(2023, 1, 5, 10), dt(2023, 1, 5, 11), fare=-5.0), "negative_amount"),
    (row(dt(2023, 1, 5, 10), dt(2023, 1, 5, 11), total=-1.0), "negative_amount"),
    (row(dt(2008, 12, 31, 10), dt(2008, 12, 31, 11)), "outside_month"),
    (row(None, dt(2023, 1, 5, 11)), "null_timestamp"),
])
def test_each_rule(spark, r, expected):
    assert reasons(add_reject_reason(frame(spark, [r]), 2023, 1)) == [expected]


def test_exact_duplicates_keep_one(spark):
    r = row(dt(2023, 1, 5, 10), dt(2023, 1, 5, 10, 20))
    out = reasons(add_reject_reason(frame(spark, [r, r, r]), 2023, 1))
    assert sorted(x or "" for x in out) == ["", "duplicate", "duplicate"]


def test_every_row_gets_exactly_one_outcome(spark):
    rows = [row(dt(2023, 1, 5, 10), dt(2023, 1, 5, 10, 20)), row(dt(2023, 1, 5, 10, 30), dt(2023, 1, 5, 10))]
    assert add_reject_reason(frame(spark, rows), 2023, 1).count() == 2


def test_derived_columns(spark):
    df = add_derived(frame(spark, [row(dt(2023, 1, 5, 10), dt(2023, 1, 5, 10, 30))]))
    r = df.collect()[0]
    assert r["trip_duration_min"] == 30.0 and r["pickup_hour"] == 10
    assert str(r["pickup_date"]) == "2023-01-05" and r["speed_mph"] == 2.0


def test_conform_handles_schema_drift(spark):
    # old-style names/types: Airport_fee capitalised, ints as doubles
    old = spark.createDataFrame(
        [(1, dt(2023, 1, 5, 10), dt(2023, 1, 5, 11), 2.0, 1.5, 1.0, "N", 3, 4, 1, 9.0, 0.0, 0.5, 0.0, 0.0, 0.3, 10.0, 0.0, 1.25)],
        "VendorID long, tpep_pickup_datetime timestamp, tpep_dropoff_datetime timestamp, passenger_count double,"
        "trip_distance double, RatecodeID double, store_and_fwd_flag string, PULocationID long, DOLocationID long,"
        "payment_type long, fare_amount double, extra double, mta_tax double, tip_amount double, tolls_amount double,"
        "improvement_surcharge double, total_amount double, congestion_surcharge double, Airport_fee double")
    out = conform(old)
    assert out.schema == CANONICAL
    assert out.collect()[0]["airport_fee"] == 1.25


def test_conform_adds_missing_columns_as_null(spark):
    df = spark.createDataFrame([(1,)], "VendorID int")
    out = conform(df)
    assert out.schema == CANONICAL and out.collect()[0]["fare_amount"] is None

"""Cleaning rules. Every input row gets exactly one outcome: clean, or one reject reason.

Rules are applied in priority order (first match wins), so
silver_rows + quarantine_rows == bronze_rows always holds.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

MAX_DURATION_MIN = 24 * 60

# (reason, condition) in priority order; condition True => reject
RULES = [
    ("null_timestamp", lambda y, m: F.col("pickup_ts").isNull() | F.col("dropoff_ts").isNull()),
    ("outside_month", lambda y, m: ~((F.year("pickup_ts") == y) & (F.month("pickup_ts") == m))),
    ("pickup_after_dropoff", lambda y, m: F.col("pickup_ts") > F.col("dropoff_ts")),
    ("duration_too_long", lambda y, m: (F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60 > MAX_DURATION_MIN),
    ("negative_amount", lambda y, m: (F.col("fare_amount") < 0) | (F.col("total_amount") < 0)),
]


def add_reject_reason(df: DataFrame, year: int, month: int) -> DataFrame:
    """Add `reject_reason` (null = clean). Exact duplicates beyond the first copy are rejected first."""
    data_cols = [c for c in df.columns]
    w = Window.partitionBy(*data_cols).orderBy(F.lit(1))
    df = df.withColumn("_dup_rank", F.row_number().over(w))
    reason = F.when(F.col("_dup_rank") > 1, F.lit("duplicate"))
    for name, cond in RULES:
        reason = reason.when(cond(year, month), F.lit(name))
    return df.withColumn("reject_reason", reason).drop("_dup_rank")


def add_derived(df: DataFrame) -> DataFrame:
    dur = (F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60
    return (df.withColumn("trip_duration_min", F.round(dur, 2))
              .withColumn("pickup_date", F.to_date("pickup_ts"))
              .withColumn("pickup_hour", F.hour("pickup_ts"))
              .withColumn("speed_mph", F.when(dur > 0, F.round(F.col("trip_distance") / (dur / 60), 2))))

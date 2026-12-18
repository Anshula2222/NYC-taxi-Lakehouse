"""Canonical Yellow-taxi schema and schema-drift handling.

Drift seen in 2022-2024 files: airport_fee vs Airport_fee, and int32/int64/double
for the same logical column. `conform` maps every variant to one schema.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType,
                               StructField, StructType, TimestampType)

CANONICAL = StructType([
    StructField("vendor_id", IntegerType()),
    StructField("pickup_ts", TimestampType()),
    StructField("dropoff_ts", TimestampType()),
    StructField("passenger_count", IntegerType()),
    StructField("trip_distance", DoubleType()),
    StructField("rate_code_id", IntegerType()),
    StructField("store_and_fwd_flag", StringType()),
    StructField("pu_location_id", IntegerType()),
    StructField("do_location_id", IntegerType()),
    StructField("payment_type", IntegerType()),
    StructField("fare_amount", DoubleType()),
    StructField("extra", DoubleType()),
    StructField("mta_tax", DoubleType()),
    StructField("tip_amount", DoubleType()),
    StructField("tolls_amount", DoubleType()),
    StructField("improvement_surcharge", DoubleType()),
    StructField("total_amount", DoubleType()),
    StructField("congestion_surcharge", DoubleType()),
    StructField("airport_fee", DoubleType()),
])

# lower-cased source name -> canonical name
RENAMES = {
    "vendorid": "vendor_id",
    "tpep_pickup_datetime": "pickup_ts",
    "tpep_dropoff_datetime": "dropoff_ts",
    "ratecodeid": "rate_code_id",
    "pulocationid": "pu_location_id",
    "dolocationid": "do_location_id",
}


def conform(df: DataFrame) -> DataFrame:
    """Rename (case-insensitive), cast to canonical types, add missing columns as null."""
    by_lower = {c.lower(): c for c in df.columns}
    out = []
    for field in CANONICAL.fields:
        src = next((by_lower[k] for k, v in RENAMES.items() if v == field.name and k in by_lower), None)
        src = src or by_lower.get(field.name.lower())
        col = F.col(f"`{src}`") if src else F.lit(None)
        out.append(col.cast(field.dataType).alias(field.name))
    return df.select(*out)

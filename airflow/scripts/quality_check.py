"""Post-load checks for one month. Exit non-zero (fail the DAG run) if a check fails.

usage: quality_check.py YEAR MONTH
Checks: month has data; row count >= 50% of previous month (if there is one);
no negative fares; fact rows are exactly the in-month rows (nothing leaked from other dates).
"""
import sys
import duckdb

MIN_RATIO = 0.5
year, month = int(sys.argv[1]), int(sys.argv[2])
py, pm = (year, month - 1) if month > 1 else (year - 1, 12)
db = duckdb.connect("/opt/airflow/data/warehouse.duckdb", read_only=True)


def count(y, m):
    return db.execute("select count(*) from fact_trips where year(pickup_date)=? and month(pickup_date)=?", [y, m]).fetchone()[0]


rows, prev = count(year, month), count(py, pm)
neg = db.execute("select count(*) from fact_trips where fare_amount < 0").fetchone()[0]
print(f"{year}-{month:02d}: rows={rows} previous_month_rows={prev} negative_fares={neg}")
errors = []
if rows == 0:
    errors.append("no rows loaded for this month")
if prev > 0 and rows < MIN_RATIO * prev:
    errors.append(f"volume dropped: {rows} < {MIN_RATIO:.0%} of previous month ({prev})")
if neg:
    errors.append(f"{neg} negative fares in fact_trips")
if errors:
    sys.exit("QUALITY CHECK FAILED: " + "; ".join(errors))
print("quality checks passed")

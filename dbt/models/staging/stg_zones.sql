select
    cast("LocationID" as integer) as zone_id,
    "Borough"      as borough,
    "Zone"         as zone_name,
    service_zone
from read_csv('s3://bronze/reference/taxi_zone_lookup/taxi_zone_lookup.csv', header = true)

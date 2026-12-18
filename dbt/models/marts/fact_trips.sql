{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='pickup_date'
) }}
-- Grain: one row per cleaned taxi trip (silver already removed exact duplicates).
-- Incremental: each run reloads the newest loaded pickup_date and everything after it,
-- replacing those dates (delete+insert on pickup_date), so new months append and a
-- partially loaded day is repaired instead of duplicated.
select
    md5(concat_ws('|',
        coalesce(cast(vendor_id as varchar), ''), cast(pickup_ts as varchar), cast(dropoff_ts as varchar),
        coalesce(cast(pickup_zone_id as varchar), ''), coalesce(cast(dropoff_zone_id as varchar), ''),
        coalesce(cast(passenger_count as varchar), ''), coalesce(cast(trip_distance as varchar), ''),
        coalesce(cast(rate_code_id as varchar), ''), coalesce(cast(payment_type_id as varchar), ''),
        coalesce(cast(fare_amount as varchar), ''), coalesce(cast(extra as varchar), ''),
        coalesce(cast(mta_tax as varchar), ''), coalesce(cast(tip_amount as varchar), ''),
        coalesce(cast(tolls_amount as varchar), ''), coalesce(cast(improvement_surcharge as varchar), ''),
        coalesce(cast(congestion_surcharge as varchar), ''), coalesce(cast(airport_fee as varchar), ''),
        coalesce(cast(total_amount as varchar), ''), coalesce(store_and_fwd_flag, '')
    )) as trip_id,
    pickup_date,
    pickup_ts,
    dropoff_ts,
    pickup_hour,
    pickup_zone_id,
    dropoff_zone_id,
    payment_type_id,
    vendor_id,
    rate_code_id,
    passenger_count,
    trip_distance,
    trip_duration_min,
    speed_mph,
    fare_amount,
    tip_amount,
    tolls_amount,
    total_amount
from {{ ref('stg_trips') }}
{% if is_incremental() %}
where pickup_date >= (select max(pickup_date) from {{ this }})
{% endif %}

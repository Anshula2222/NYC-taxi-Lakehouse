-- Per pickup zone per day: volume, revenue, average fare and duration.
select
    pickup_date,
    pickup_zone_id,
    count(*)                         as trips,
    round(sum(total_amount), 2)      as revenue,
    round(avg(fare_amount), 2)       as avg_fare,
    round(avg(trip_duration_min), 2) as avg_duration_min
from {{ ref('fact_trips') }}
group by 1, 2

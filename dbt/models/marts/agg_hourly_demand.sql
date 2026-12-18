-- Demand by hour of day and day of week, with tip rate for credit-card trips.
select
    d.day_of_week,
    d.day_name,
    f.pickup_hour,
    count(*)                         as trips,
    round(avg(f.total_amount), 2)    as avg_total,
    round(avg(f.tip_amount / nullif(f.fare_amount, 0)) filter (where f.payment_type_id = 1), 4) as avg_tip_rate_card
from {{ ref('fact_trips') }} f
join {{ ref('dim_date') }} d on d.date_id = f.pickup_date
group by 1, 2, 3

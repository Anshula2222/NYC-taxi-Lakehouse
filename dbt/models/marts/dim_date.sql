select
    cast(d as date)                         as date_id,
    year(d)                                 as year,
    month(d)                                as month,
    day(d)                                  as day,
    dayofweek(d)                            as day_of_week,   -- 0 = Sunday
    dayname(d)                              as day_name,
    isodow(d) >= 6                          as is_weekend,
    strftime(d, '%Y-%m')                    as year_month
from generate_series(date '2022-01-01', date '2024-12-31', interval 1 day) as t(d)

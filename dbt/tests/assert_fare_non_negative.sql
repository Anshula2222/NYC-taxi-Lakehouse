-- Custom test: silver should have removed negative fares; any row returned is a failure.
select * from {{ ref('fact_trips') }} where fare_amount < 0

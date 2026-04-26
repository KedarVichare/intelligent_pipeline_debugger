{{ config(materialized='table') }}

select
    cast(pickup_at as date) as trip_date,
    count(*) as trip_count,
    sum(total_amount) as revenue,
    sum(fare_amount) as fare_revenue,
    sum(tip_amount) as tip_revenue,
    avg(trip_distance) as avg_distance
from {{ ref('stg_yellow_trips') }}
group by 1
order by 1

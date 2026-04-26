{{ config(materialized='table') }}

select
    extract(hour from pickup_at)::integer as pickup_hour,
    count(*) as trip_count,
    avg(total_amount) as avg_revenue,
    avg(passenger_count) as avg_passengers
from {{ ref('stg_yellow_trips') }}
group by 1
order by 1

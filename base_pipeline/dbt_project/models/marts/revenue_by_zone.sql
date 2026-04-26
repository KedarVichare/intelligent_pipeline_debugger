{{ config(materialized='table') }}

select
    pickup_location_id,
    count(*) as trip_count,
    sum(total_amount) as revenue,
    avg(trip_distance) as avg_distance,
    avg(fare_amount) as avg_fare
from {{ ref('stg_yellow_trips') }}
where pickup_location_id is not null
group by 1
order by revenue desc

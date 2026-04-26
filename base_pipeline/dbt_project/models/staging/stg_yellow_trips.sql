{{ config(materialized='view') }}

with src as (
    select * from {{ source('taxi', 'raw_trips') }}
),

cleaned as (
    select
        cast(VendorID as integer) as vendor_id,
        cast(tpep_pickup_datetime as timestamp) as pickup_at,
        cast(tpep_dropoff_datetime as timestamp) as dropoff_at,
        cast(passenger_count as double) as passenger_count,
        cast(trip_distance as double) as trip_distance,
        cast(PULocationID as integer) as pickup_location_id,
        cast(DOLocationID as integer) as dropoff_location_id,
        cast(fare_amount as double) as fare_amount,
        cast(total_amount as double) as total_amount,
        cast(tip_amount as double) as tip_amount
    from src
)

select * from cleaned
where pickup_at is not null

{{
    config(
        materialized='table',
        engine='MergeTree',
        order_by='(trip_date, pu_location_id)',
        partition_by='toYYYYMM(trip_date)',
        settings={'allow_nullable_key': 1},
        schema='gold',
        alias='taxi_daily',
    )
}}

-- Gold: daily revenue + trip counts per pickup zone.
SELECT
    toDate(pickup_datetime)             AS trip_date,
    pu_location_id,
    count()                             AS trip_count,
    sum(total_amount)                   AS total_revenue,
    avg(total_amount)                   AS avg_fare,
    sum(trip_distance_mi)               AS total_distance_mi,
    avg(trip_distance_mi)               AS avg_distance_mi
FROM {{ ref('silver_taxi_trips') }}
GROUP BY trip_date, pu_location_id

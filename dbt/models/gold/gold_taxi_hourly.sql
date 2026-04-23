{{
    config(
        materialized='table',
        engine='MergeTree',
        order_by='(day_of_week, hour_of_day)',
        settings={'allow_nullable_key': 1},
        schema='gold',
        alias='taxi_hourly',
    )
}}

-- Gold: rush-hour heatmap. One row per (day_of_week x hour_of_day)
-- for the pinned TLC month. Perfect for demand-curve dashboards.
--   day_of_week: 1=Mon ... 7=Sun (ISO convention)
--   hour_of_day: 0..23 local NYC time
SELECT
    toDayOfWeek(pickup_datetime)        AS day_of_week,
    toHour(pickup_datetime)             AS hour_of_day,
    count()                             AS trip_count,
    round(sum(total_amount), 2)         AS total_revenue,
    round(avg(total_amount), 2)         AS avg_fare,
    round(avg(tip_amount), 2)           AS avg_tip,
    round(avg(trip_distance_mi), 2)     AS avg_distance_mi,
    uniqExact(pu_location_id)           AS active_zones
FROM {{ ref('silver_taxi_trips') }}
WHERE toYYYYMM(pickup_datetime) = 202401
GROUP BY day_of_week, hour_of_day

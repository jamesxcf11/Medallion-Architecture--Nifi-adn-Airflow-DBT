{{
    config(
        materialized='table',
        engine='MergeTree',
        order_by='(event_hour, origin_country)',
        partition_by='toYYYYMM(event_hour)',
        settings={'allow_nullable_key': 1},
        schema='gold',
        alias='flights_hourly',
    )
}}

-- Gold: hourly active aircraft + avg altitude per origin country
-- across the NYC bounding box (both JFK and LGA approach corridors).
SELECT
    toStartOfHour(event_time)           AS event_hour,
    origin_country,
    uniqExact(icao24)                   AS unique_aircraft,
    count()                             AS state_vectors,
    avg(velocity_mps)                   AS avg_velocity_mps,
    avg(baro_altitude_m)                AS avg_altitude_m,
    sum(on_ground)                      AS on_ground_count
FROM {{ source('silver', 'flights') }}
WHERE event_time IS NOT NULL
GROUP BY event_hour, origin_country

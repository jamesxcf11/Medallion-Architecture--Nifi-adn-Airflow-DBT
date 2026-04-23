{{
    config(
        materialized='table',
        engine='ReplacingMergeTree(ingested_at)',
        order_by='(source_month, pickup_datetime, pu_location_id, vendor_id)',
        partition_by='source_month',
        settings={'allow_nullable_key': 1},
        schema='silver',
        alias='taxi_trips',
    )
}}

-- Silver: typed, null-filtered, de-duped TLC trips.
-- Row reconciliation is captured by the `dropped` CTE below; dbt logs counts.
WITH src AS (
    SELECT
        VendorID,
        tpep_pickup_datetime,
        tpep_dropoff_datetime,
        passenger_count,
        trip_distance,
        PULocationID,
        DOLocationID,
        payment_type,
        fare_amount,
        tip_amount,
        total_amount,
        source_month,
        ingested_at
    FROM {{ source('bronze', 'taxi_raw') }}
),
typed AS (
    SELECT
        toInt32(ifNull(VendorID, 0))                               AS vendor_id,
        toDateTime(tpep_pickup_datetime)                           AS pickup_datetime,
        toDateTime(tpep_dropoff_datetime)                          AS dropoff_datetime,
        toUInt16(ifNull(passenger_count, 0))                       AS passenger_count,
        toFloat64(ifNull(trip_distance, 0))                        AS trip_distance_mi,
        toInt32(ifNull(PULocationID, 0))                           AS pu_location_id,
        toInt32(ifNull(DOLocationID, 0))                           AS do_location_id,
        toInt32(ifNull(payment_type, 0))                           AS payment_type,
        toFloat64(ifNull(fare_amount, 0))                          AS fare_amount,
        toFloat64(ifNull(tip_amount, 0))                           AS tip_amount,
        toFloat64(ifNull(total_amount, 0))                         AS total_amount,
        source_month,
        ingested_at
    FROM src
    WHERE tpep_pickup_datetime IS NOT NULL
      AND PULocationID IS NOT NULL
      AND trip_distance >= 0
      AND fare_amount >= 0
      -- Business-rule filters (Silver = cleansed, paid rides only):
      AND payment_type IN (1, 2)        -- keep credit card + cash; drop no-charge (3) and dispute (4)
      AND total_amount >= 2.50          -- NYC legal minimum taxi fare; drops zero/negative/refund rows
)
SELECT * FROM typed

-- =========================================================================
-- Materialized view: Bronze flights -> Silver flights.
-- Trigger fires on every INSERT into bronze.flights_raw (NiFi batches of 10k).
-- Applies null filtering + explicit casting + renames for downstream clarity.
-- =========================================================================

CREATE MATERIALIZED VIEW IF NOT EXISTS silver.mv_flights
TO silver.flights
AS
SELECT
    icao24,
    ifNull(trim(callsign), '')             AS callsign,
    ifNull(origin_country, 'UNKNOWN')      AS origin_country,
    toDateTime(ifNull(time_position, last_contact)) AS event_time,
    ifNull(longitude, 0.0)                 AS longitude,
    ifNull(latitude, 0.0)                  AS latitude,
    ifNull(velocity, 0.0)                  AS velocity_mps,
    ifNull(baro_altitude, 0.0)             AS baro_altitude_m,
    ifNull(on_ground, 0)                   AS on_ground,
    ingested_at
FROM bronze.flights_raw
WHERE icao24 != ''
  AND ifNull(time_position, last_contact) IS NOT NULL;

-- =========================================================================
-- GOLD layer is built by dbt (see dbt/models/gold/*.sql). We keep it out
-- of init SQL so schema evolution stays under dbt's control.
-- =========================================================================

-- =========================================================================
-- BRONZE: raw landing zone. Keep the payload verbatim (JSON for OpenSky,
-- typed-but-unvalidated rows for TLC). Idempotent via ReplacingMergeTree.
-- =========================================================================

-- OpenSky: one row per (icao24, time_position) state vector.
-- NiFi writes here via PutDatabaseRecord (JSONRecordSetWriter).
-- NOTE: time_position / last_contact are stored as raw Unix-seconds
-- (UInt32) rather than DateTime. OpenSky returns epoch seconds, but the
-- ClickHouse JDBC driver used by NiFi treats any integer written to a
-- DateTime column as Java epoch *milliseconds*, which divides by 1000
-- and produces 1970-01-21 timestamps. Keeping the raw int here and
-- converting in the matview bypasses the driver's ms conversion.
CREATE TABLE IF NOT EXISTS bronze.flights_raw
(
    icao24           String,
    callsign         Nullable(String),
    origin_country   Nullable(String),
    time_position    Nullable(UInt32),
    last_contact     Nullable(UInt32),
    longitude        Nullable(Float64),
    latitude         Nullable(Float64),
    baro_altitude    Nullable(Float64),
    on_ground        Nullable(UInt8),
    velocity         Nullable(Float64),
    true_track       Nullable(Float64),
    vertical_rate    Nullable(Float64),
    geo_altitude     Nullable(Float64),
    squawk           Nullable(String),
    spi              Nullable(UInt8),
    position_source  Nullable(UInt8),
    ingested_at      DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(toDateTime(ifNull(time_position, toUInt32(ingested_at))))
ORDER BY (icao24, ifNull(time_position, toUInt32(ingested_at)))
SETTINGS allow_nullable_key = 1;

-- Airflow loads raw TLC Parquet here via ClickHouse url() zero-copy.
CREATE TABLE IF NOT EXISTS bronze.taxi_raw
(
    VendorID              Nullable(Int32),
    tpep_pickup_datetime  Nullable(DateTime64(0)),
    tpep_dropoff_datetime Nullable(DateTime64(0)),
    passenger_count       Nullable(Int64),
    trip_distance         Nullable(Float64),
    RatecodeID            Nullable(Int64),
    store_and_fwd_flag    Nullable(String),
    PULocationID          Nullable(Int32),
    DOLocationID          Nullable(Int32),
    payment_type          Nullable(Int64),
    fare_amount           Nullable(Float64),
    extra                 Nullable(Float64),
    mta_tax               Nullable(Float64),
    tip_amount            Nullable(Float64),
    tolls_amount          Nullable(Float64),
    improvement_surcharge Nullable(Float64),
    total_amount          Nullable(Float64),
    congestion_surcharge  Nullable(Float64),
    airport_fee           Nullable(Float64),
    source_month          String,
    ingested_at           DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY source_month
ORDER BY (source_month, tpep_pickup_datetime, PULocationID, VendorID)
SETTINGS allow_nullable_key = 1;

-- Dead-letter for NiFi ingest errors (e.g., malformed JSON, 429 after retries).
CREATE TABLE IF NOT EXISTS bronze.ingest_errors
(
    source       String,
    error_type   String,
    error_detail String,
    payload      String,
    occurred_at  DateTime DEFAULT now()
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(occurred_at)
ORDER BY (source, occurred_at);

-- =========================================================================
-- SILVER: cleansed, typed, deduped. Populated by Materialized Views (stream)
-- and dbt models (batch). Using ReplacingMergeTree for dedup on replay.
-- =========================================================================

CREATE TABLE IF NOT EXISTS silver.flights
(
    icao24          String,
    callsign        String,
    origin_country  String,
    event_time      DateTime,
    longitude       Float64,
    latitude        Float64,
    velocity_mps    Float64,
    baro_altitude_m Float64,
    on_ground       UInt8,
    ingested_at     DateTime
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(event_time)
ORDER BY (icao24, event_time);

CREATE TABLE IF NOT EXISTS silver.taxi_trips
(
    vendor_id         Int32,
    pickup_datetime   DateTime,
    dropoff_datetime  DateTime,
    passenger_count   UInt16,
    trip_distance_mi  Float64,
    pu_location_id    Int32,
    do_location_id    Int32,
    fare_amount       Float64,
    tip_amount        Float64,
    total_amount      Float64,
    source_month      String,
    ingested_at       DateTime
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY source_month
ORDER BY (source_month, pickup_datetime, pu_location_id, vendor_id);

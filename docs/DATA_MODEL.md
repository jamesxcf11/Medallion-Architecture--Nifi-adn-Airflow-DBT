# Data Model — Layers, Filters, Gold Catalog

Companion to `@docs/BUILD_NOTES.md`. This doc describes **what** ends
up in each table and **why**, with exact row counts from the live run.

---

## 1. Layer Overview

| Layer | Philosophy | Who queries it | Size today |
|---|---|---|---|
| 🥉 **Bronze** | *Immutable raw history.* Every byte we received, exactly as it arrived. Rewritten only by idempotent backfills (drop-partition + reload). | Pipeline replays, audit, debugging | 2.88 M rows / 84 MB |
| 🥈 **Silver** | *Cleansed + business-valid.* Typed, null-filtered, de-duped, payment-type-gated, minimum-fare-gated. One row per real paid ride. | Data scientists, ad-hoc SQL | 2.71 M rows / 70 MB |
| 🥇 **Gold** | *Pre-aggregated for analysts.* Small flat tables answering a specific business question each. | BI tools, dashboards, executives | ~7 k rows / 182 KB |

**Ratio Bronze → Gold: ~460× smaller.** A dashboard query that would
have scanned 2.88 M rows scans 6,759 instead.

---

## 2. Source Systems

| Stream | URL | Cadence | Target |
|---|---|---|---|
| NYC TLC Yellow Taxi (batch) | `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{YYYY-MM}.parquet` | Monthly (~3 M rows / file) | `bronze.taxi_raw` |
| OpenSky state vectors (stream) | `https://opensky-network.org/api/states/all?lamin=40.5&lamax=41.0&lomin=-74.3&lomax=-73.7` | Every 15 s | `bronze.flights_raw` |

Both are **100 % free public APIs** — no keys required for our usage
profile.

---

## 3. Bronze Layer

### `bronze.taxi_raw`

- **Engine:** `ReplacingMergeTree(ingested_at)` — same-PK re-inserts
  collapse on merge; safe to re-run any month without duplicating rows.
- **Partition:** `source_month` (YYYY-MM string).
- **Primary key / ORDER BY:** `(source_month, tpep_pickup_datetime, PULocationID, VendorID)`.
- **Columns:** all 19 TLC columns preserved as `Nullable(T)` plus
  `source_month` and `ingested_at`.
- **Setting:** `allow_nullable_key = 1` (TLC schema has nullable keys).

### `bronze.flights_raw`

- **Engine:** `ReplacingMergeTree(ingested_at)`.
- **Partition:** `toYYYYMM(ifNull(time_position, ingested_at))`.
- **ORDER BY:** `(icao24, ifNull(time_position, ingested_at))`.
- **Columns:** 17 fields from OpenSky's `/states/all` response, all
  kept nullable to survive partial state vectors.

### `bronze.ingest_errors`

Dead-letter table for NiFi failures after 5 retries. `source`,
`error_type`, `error_detail`, `payload`, `occurred_at`.

---

## 4. Silver Layer — Filter Rules

`silver.taxi_trips` is the centrepiece. Source:
`@dbt/models/silver/silver_taxi_trips.sql`.

### 4.1 Exact filter rules

```sql
WHERE tpep_pickup_datetime IS NOT NULL   -- rule A: require anchor time
  AND PULocationID IS NOT NULL           -- rule B: require pickup zone
  AND trip_distance >= 0                 -- rule C: no negative meters
  AND fare_amount   >= 0                 -- rule D: no negative fares
  AND payment_type IN (1, 2)             -- rule E: credit card or cash only
  AND total_amount >= 2.50               -- rule F: NYC legal minimum fare
```

### 4.2 What each rule removes

| Rule | What it keeps | What it drops | Business rationale |
|---|---|---|---|
| A | rides with a valid pickup time | rows where the meter never logged a start | anchor for time-series |
| B | rides with a known pickup zone | rows where GPS failed to resolve | required for geography rollups |
| C + D | rides with non-negative meter readings | meter-reset / refund artefacts | prevent negative-revenue ghost rows |
| **E** | **credit card (1) + cash (2)** | type 3 (no charge), type 4 (dispute) | only count real paid rides; disputes and freebies distort revenue metrics |
| **F** | rides paying at least the legal minimum | zero / negative / refund totals | filter out the remaining revenue artefacts |

### 4.3 Row reconciliation (from live run)

| | Rows |
|---|---|
| Bronze input (`bronze.taxi_raw`) | 2,888,510 |
| After A + B + C + D (null / negative) | ~2,885,619 |
| After E (payment-type gate) | ~2,709,965 |
| After F (min-fare gate) | **2,709,552** |
| **Total dropped** | **~179 k (6.2 %)** |

### 4.4 Schema transformations applied alongside filters

- Every nullable source column cast to a concrete type with `ifNull`
  defaults: `toInt32(ifNull(VendorID, 0))`, `toDateTime(...)`,
  `toFloat64(ifNull(..., 0))`, etc.
- Columns renamed to `snake_case` matching dbt conventions:
  `VendorID → vendor_id`, `tpep_pickup_datetime → pickup_datetime`,
  `trip_distance → trip_distance_mi`.
- `source_month` and `ingested_at` carried through for lineage.

### 4.5 Silver engine

- `ReplacingMergeTree(ingested_at)`.
- Partition `source_month`, ORDER BY
  `(source_month, pickup_datetime, pu_location_id, vendor_id)`.
- `allow_nullable_key = 1` — defensive against edge cases.

### 4.6 `silver.flights`

Built by a **ClickHouse materialized view** (not a dbt model) defined
in `@clickhouse/init/03_matviews.sql`. As Bronze receives new OpenSky
state vectors from NiFi, they flow automatically into Silver with:
- Typed coercion (`toInt32`, `toFloat64`, `toDateTime`).
- Null-filter on the row key: `icao24 IS NOT NULL AND time_position IS NOT NULL`.

No filtering beyond null-key removal — OpenSky state vectors are
inherently clean; we just type them.

---

## 5. Gold Layer — Catalog

Every Gold table has an `accepted_values` or `not_null` dbt test
guarding its key columns, so `dbt build` catches regressions
automatically.

### 5.1 `gold.taxi_daily` — 6,759 rows

| Column | Type | Meaning |
|---|---|---|
| `trip_date` | `Date` | Calendar day (NYC local) |
| `pu_location_id` | `Int32` | NYC taxi-zone ID (1–263) |
| `trip_count` | `UInt64` | Number of rides that started in that zone that day |
| `total_revenue` | `Float64` | Sum of `total_amount` (USD) |
| `avg_fare` | `Float64` | Mean `total_amount` |
| `total_distance_mi` | `Float64` | Sum of `trip_distance_mi` |
| `avg_distance_mi` | `Float64` | Mean `trip_distance_mi` |

- **Engine:** `MergeTree`, partitioned by `toYYYYMM(trip_date)`.
- **Source:** `@dbt/models/gold/gold_taxi_daily.sql`.
- **Answers:** "Which zones earned most per day? What's the daily
  revenue trend?"
- **Key finding from Jan 2024:** JFK (zone 132) totalled **$10.8 M**
  across 133 k trips — #1 revenue zone, ~2× LaGuardia (zone 138).

### 5.2 `gold.taxi_hourly` — 168 rows

| Column | Type | Meaning |
|---|---|---|
| `day_of_week` | `UInt8` | 1=Mon … 7=Sun (ISO) |
| `hour_of_day` | `UInt8` | 0..23, NYC local |
| `trip_count` | `UInt64` | Rides starting in that hour-slot |
| `total_revenue` | `Float64` | Sum USD |
| `avg_fare` | `Float64` | Mean USD |
| `avg_tip` | `Float64` | Mean tip USD |
| `avg_distance_mi` | `Float64` | Mean miles |
| `active_zones` | `UInt64` | Distinct pickup zones active in that slot |

- **Engine:** `MergeTree`, ORDER BY `(day_of_week, hour_of_day)`.
- **Source:** `@dbt/models/gold/gold_taxi_hourly.sql`.
- **Answers:** "When is the rush? Which day × hour combos are peak?"
- **Key finding from Jan 2024:** **Wed 18:00 = 34,471 trips** (the
  single busiest hour). Quietest slot is **Tue/Wed 03:00 (~800)**.
  Weekend late-night (Fri/Sat 23:00–03:00) is its own secondary peak.

### 5.3 `gold.flights_hourly` — 0 rows (structure ready)

| Column | Type | Meaning |
|---|---|---|
| `event_hour` | `DateTime` | Hour bucket in UTC |
| `origin_country` | `String` | Country of aircraft registration (this is the "country" dimension) |
| `unique_aircraft` | `UInt64` | Distinct `icao24` seen |
| `state_vectors` | `UInt64` | Total samples |
| `avg_velocity_mps` | `Float64` | Mean ground-speed |
| `avg_altitude_m` | `Float64` | Mean barometric altitude |
| `on_ground_count` | `UInt64` | Vectors flagged `on_ground=true` |

- **Source:** `@dbt/models/gold/gold_flights_hourly.sql`.
- **Answers:** "Which countries had aircraft over NYC, when, and how
  busy?" (Great cross-domain signal with taxi airport pickups.)
- **Blocker:** populates once the NiFi flow is started in the UI; the
  hourly `dbt_refresh_gold` DAG takes care of rebuilding.

---

## 6. Idempotency Contract

All three layers are designed so re-running a pipeline never
duplicates rows:

- **Bronze batch** (`@pipeline/load.py`) runs
  `ALTER TABLE ... DROP PARTITION '{month}'` before streaming the
  month back in. Safe to re-trigger any `tlc_batch` DAG run.
- **Bronze stream** uses `ReplacingMergeTree` — NiFi can safely retry
  a batch after a 429 and the older version of a `(icao24, time_position)`
  row will be collapsed at merge time.
- **Silver + Gold** are dbt `materialized='table'` → dbt drops and
  rebuilds each model on every `dbt build`. No accumulation.

---

## 7. Handy Queries

```sql
-- What's currently in each layer?
SELECT database || '.' || name AS tbl,
       total_rows,
       formatReadableSize(total_bytes) AS size
FROM system.tables
WHERE database IN ('bronze','silver','gold')
ORDER BY database, name;

-- Confirm silver filter rules are in force:
SELECT payment_type, count() FROM silver.taxi_trips GROUP BY payment_type;
-- (should return only types 1 and 2)

SELECT min(total_amount) FROM silver.taxi_trips;
-- (should return a value >= 2.50)

-- Rush-hour heatmap (one row = one hour of the week):
SELECT day_of_week, hour_of_day, trip_count
FROM gold.taxi_hourly
ORDER BY trip_count DESC
LIMIT 10;
```

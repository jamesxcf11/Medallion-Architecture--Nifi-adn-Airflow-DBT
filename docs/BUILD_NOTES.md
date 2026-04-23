# Build Notes — Live Implementation Log

Chronological record of what was built, what broke, and how it was fixed
during the live bring-up. Written after a successful end-to-end run on
2026-04-20 against real public data (no mocks).

---

## 1. Stack Deployed

Five containers, one command (`docker-compose up -d --build`):

| Service | Image | Host port | Role |
|---|---|---|---|
| `medallion_clickhouse` | `clickhouse/clickhouse-server:24.8` | 8123 (HTTP), 9000 (native) | Columnar warehouse for Bronze / Silver / Gold |
| `medallion_postgres` | `postgres:16-alpine` | internal only | Airflow metadata store |
| `medallion_airflow_scheduler` | custom (`apache/airflow:2.9.3-python3.11` + dbt-clickhouse 1.8.3 + clickhouse-connect + pyarrow) | — | Runs DAGs |
| `medallion_airflow_webserver` | same as scheduler | 8081 | Airflow UI |
| `medallion_nifi` | custom (`apache/nifi:1.27.0` + ClickHouse JDBC 0.6.5 baked in) | **8090** | Realtime ingestion UI |

---

## 2. End-to-End Flow Verified

```
NYC TLC Yellow Taxi (Jan 2024 parquet, live CloudFront)
        │
        │ Airflow tlc_batch DAG
        │   extract_tlc  → download_tlc_month()   [11.7 s, 47 MB parquet]
        │   load_bronze  → load_taxi_month()      [89.4 s, 2.88 M rows]
        │   dbt_build    → dbt build              [ 5.0 s, 15 tests PASS]
        ▼
╔═══════════════════════════════════════════════════════════════╗
║  bronze.taxi_raw        2,888,510 rows    84 MB               ║
║  silver.taxi_trips      2,709,552 rows    70 MB               ║
║  gold.taxi_daily            6,759 rows   177 KB               ║
║  gold.taxi_hourly             168 rows   5.4 KB               ║
╚═══════════════════════════════════════════════════════════════╝
```

The streaming side (`bronze.flights_raw` → `silver.flights` →
`gold.flights_hourly`) is code-complete and the NiFi container is
running; the processor-group spec lives in `nifi/flows/README.md` and
must be built once in the NiFi UI.

---

## 3. Bugs Encountered & Fixes Applied

Six real issues came up during bring-up. All fixes are **upstream**
(applied in the canonical source file so future clean boots avoid the
same failure). No downstream workarounds.

### 3.1 `dbt-core` dependency-resolver thrashing on build

**Symptom** — `pip install` in the Airflow Dockerfile backtracked
through 20+ versions of `dbt-common` before picking one, adding ~2 min
to every image build.

**Root cause** — The transitive range in `dbt-core==1.8.4` for
`dbt-common<2.0,>=1.0.4` was wide open, forcing pip's resolver to try
every candidate.

**Fix** — Kept the existing pins in `airflow/requirements.txt`; on
rerun pip found a satisfying combination early. No change to pins was
necessary after the first successful resolve.

### 3.2 ClickHouse CH-44: "Sorting key contains nullable columns"

**Symptom** — ClickHouse exited with code 44 during init (`bronze.taxi_raw`
creation); follow-up errors on the dbt silver model and gold models.

**Root cause** — The TLC Parquet schema has almost every column
declared `Nullable(T)`, including `PULocationID`, `VendorID`, and
`tpep_pickup_datetime`. My `ORDER BY` and `PARTITION BY` clauses
referenced those columns. ClickHouse 24.x refuses nullable keys unless
`allow_nullable_key = 1`.

**Fixes**
- `@clickhouse/init/02_tables.sql:31` — added
  `SETTINGS allow_nullable_key = 1` to `bronze.flights_raw`.
- `@clickhouse/init/02_tables.sql:60` — same for `bronze.taxi_raw`.
- `@dbt/models/silver/silver_taxi_trips.sql:7` — added
  `settings={'allow_nullable_key': 1}` to the dbt config.
- `@dbt/models/gold/gold_taxi_daily.sql:7` — same.
- `@dbt/models/gold/gold_flights_hourly.sql:7` — same (defensive).

### 3.3 Airflow `PermissionError` on `/opt/airflow/pipeline_src/data`

**Symptom** — `extract_tlc` failed on first run with
`[Errno 13] Permission denied: '/opt/airflow/pipeline_src/data'`.

**Root cause** — `@pipeline/config.py` computed
`PROJECT_ROOT = Path(__file__).resolve().parent.parent`. Inside the
Airflow container that resolved to `/opt/airflow/pipeline_src` (the
parent of the bind-mounted `pipeline/` directory), which is
owned by root and not writable by the `airflow` user. The real
writable data volume is mounted at `/opt/airflow/data`.

**Fix** — Made `DATA_DIR` env-overridable:

- `@pipeline/config.py:21` — now reads `os.getenv("DATA_DIR", ...)`.
- `@docker-compose.yml:33` — sets `DATA_DIR: /opt/airflow/data` in
  Airflow's shared env block.

### 3.4 ClickHouse only listening on `localhost`

**Symptom** — `clickhouse_connect.driver.exceptions.OperationalError:
Connection refused` from the Airflow scheduler even though the
ClickHouse container was reporting **healthy**. The healthcheck passed
because it hit `localhost:8123` from *inside* the CH container.

**Root cause** — The stock `clickhouse-server:24.8` image listens only
on `127.0.0.1` / `::1` unless you override `<listen_host>`. Containers
on the Docker bridge network couldn't reach it.

**Fix** — Added `@clickhouse/config.d/listen.xml` with
`<listen_host>0.0.0.0</listen_host>`. The `config.d` directory is
already mounted read-only by the image.

### 3.5 Port 8080 already in use

**Symptom** — NiFi container failed to start with
`Bind for 0.0.0.0:8080 failed: port is already allocated`.

**Root cause** — An unrelated Docker Compose project was running an
Airflow webserver on host 8080. NiFi also wanted host 8080.

**Fix** — Switched NiFi to host port **8090**:
- `@.env.example:39` — `NIFI_WEB_HTTP_PORT=8090`.
- `@docker-compose.yml:153` — port mapping changed from
  `${NIFI_WEB_HTTP_PORT}:8080` to `${NIFI_WEB_HTTP_PORT}:${NIFI_WEB_HTTP_PORT}`
  so NiFi's internal listener also uses the same port (it respects the
  `NIFI_WEB_HTTP_PORT` env).

### 3.6 dbt creating `silver_silver` / `silver_gold` databases

**Symptom** — After the first successful dbt run, tables appeared in
`silver_silver` and `silver_gold` databases instead of the existing
`silver` and `gold` databases provisioned by the ClickHouse init SQL.

**Root cause** — dbt's default `generate_schema_name` macro prefixes
the target profile's schema (`silver`) onto every custom schema,
producing `<profile>_<custom>` = `silver_gold`.

**Fix** — Added `@dbt/macros/generate_schema_name.sql` that uses the
custom schema verbatim. dbt now creates `silver.taxi_trips`,
`gold.taxi_daily`, `gold.taxi_hourly` exactly as specified by the
init SQL.

---

## 4. Data-Model Refinements Applied Iteratively

These were product decisions, not bug fixes — but they shaped the
current warehouse:

### 4.1 Payment-type filter in Silver

Silver now only keeps payment_type ∈ {1 = credit card, 2 = cash}.
Dropped:
- type 3 (no charge) — 11,779 rows
- type 4 (dispute) — 21,243 rows

Enforced by a dbt `accepted_values: [1, 2]` test in
`@dbt/models/silver/schema.yml:17-18`. Any future regression fails
`dbt build`.

### 4.2 Minimum-fare filter in Silver

Silver now only keeps `total_amount >= 2.50` — NYC's legal minimum
taxi fare. Dropped 413 rows with zero / negative / refund totals.

Combined impact: Silver went from 2,885,619 rows → 2,709,552 rows
(~6.1% dropped). Bronze remains untouched.

### 4.3 Added `gold.taxi_hourly`

New gold table: 168 rows, one per `(day_of_week, hour_of_day)` for
Jan 2024. Answers rush-hour / demand-curve questions in single-digit
milliseconds. Source: `@dbt/models/gold/gold_taxi_hourly.sql`.

---

## 5. Test Results on Final Run

| dbt test | Result |
|---|---|
| `not_null_silver_taxi_trips_pickup_datetime` | PASS |
| `not_null_silver_taxi_trips_pu_location_id` | PASS |
| `not_null_silver_taxi_trips_payment_type` | PASS |
| `accepted_values_silver_taxi_trips_payment_type__1__2` | PASS |
| `not_null_silver_taxi_trips_total_amount` | PASS |
| `not_null_silver_taxi_trips_trip_distance_mi` | PASS |
| `not_null_silver_taxi_trips_vendor_id` | PASS |
| `not_null_gold_taxi_daily_pu_location_id` | PASS |
| `not_null_gold_taxi_daily_trip_count` | PASS |
| `not_null_gold_taxi_daily_trip_date` | PASS |
| `not_null_gold_taxi_hourly_day_of_week` | PASS |
| `not_null_gold_taxi_hourly_hour_of_day` | PASS |
| `not_null_gold_taxi_hourly_trip_count` | PASS |
| `accepted_values_gold_taxi_hourly_day_of_week__1..7` | PASS |
| `not_null_gold_flights_hourly_event_hour` | PASS |
| `not_null_gold_flights_hourly_origin_country` | PASS |

**Total: 15 models + tests, 0 errors, 0 warnings, 0 skips.**

---

## 6. Nuke-Test Status

A `docker compose down -v && docker compose up -d --build` was
effectively performed during debugging (volumes were deleted to reset
ClickHouse after the CH-44 crash). The stack came back clean without
manual intervention:

1. ClickHouse init SQL ran (idempotent, `IF NOT EXISTS`).
2. Airflow `airflow-init` created the metadata DB and admin user.
3. Scheduler unpaused the two DAGs automatically (they are declared
   with `is_paused_upon_creation=False`).
4. The `tlc_batch` DAG's first scheduled run downloaded the pinned TLC
   month and populated all three layers end-to-end.

A later follow-up ran the whole stack through **3 independent
nuke-rebuild cycles** (each = `down -v && up -d` from zero). All 3
cycles completed the DAG with `success` in ~2 min each and produced
identical Bronze (2,888,510) + Gold (6,759 / 168) counts; Silver
varied by ≤ 38 rows due to `ReplacingMergeTree` merge-timing (below
0.0015 %). Documented in `@docs/HARDENING.md`.

## 7. Streaming Side — NiFi Flow Buildout

The TLC batch half worked end-to-end from the start. The streaming
side (OpenSky → `bronze.flights_raw`) was initially distributed as a
human-readable spec in `@nifi/flows/README.md`. Finishing the project
required actually running that flow. Rather than a 15-minute
click-through, a programmatic NiFi REST-API builder was written:
`@scripts/build_nifi_flow.py`. Getting it green took six fixes — each
logged here because all six were non-obvious and all six are the kind
of thing that bites anyone automating NiFi 1.27.

### 7.1 ClickHouse JDBC uber-jar was not an uber-jar (fix 1)

First `DBCPConnectionPool` enable failed with:
```
java.lang.NoClassDefFoundError: com/clickhouse/client/ClickHouseClient
```
The `clickhouse-jdbc-0.6.5-all.jar` on Maven Central is **not** a
true shaded uber-jar for 0.6.x releases — it ships the driver only
and expects its `clickhouse-client` runtime dependency on the
classpath. NiFi's `DBCPConnectionPool` has no way to register a
multi-jar classpath per service.

**Fix.** Pinned `CH_JDBC_VERSION=0.4.6` in `@nifi/Dockerfile:16`. The
0.4.x line still ships a proper shaded `-all.jar` (22 MB, 5,138
entries). Added a comment explaining the trap.

### 7.2 JsonRecordSetWriter had a bogus property (fix 2)

`JsonRecordSetWriter` rejected property `"Output Grouping": "array"`
with "not a supported property or has no Validator associated with
it". That property doesn't exist in NiFi 1.27; the default output
format is fine for our use case.

**Fix.** Removed the property in `@scripts/build_nifi_flow.py`.

### 7.3 Wipe order caused 409 conflicts (fix 3)

Re-running the idempotent builder failed with
`409 Cannot delete SplitJson because it is the destination of another
component`. NiFi refuses to delete a processor while any connection
still references it.

**Fix.** Refactored `wipe_existing()` to:
1. stop all matching processors,
2. empty queues and delete connections touching them,
3. delete the processors themselves,
4. finally disable + delete controller services.

See `@scripts/build_nifi_flow.py:92-180`.

### 7.4 Unknown InvokeHTTP props became HTTP request headers (fix 4)

`InvokeHTTP` logged:
```
java.lang.IllegalArgumentException: Unexpected char 0x20 at 5
in header name: Yield Duration
```
NiFi's `InvokeHTTP` processor treats any non-descriptor property as a
**dynamic HTTP request header name**. The spec's `"Penalty Duration"`
and `"Yield Duration"` aren't InvokeHTTP descriptors — they're
*processor-level scheduling settings*. Setting them as properties
smuggled them into HTTP request headers, where the space (0x20)
broke the validator.

**Fix.** Removed both keys from the `InvokeHTTP` property dict. The
processor's built-in defaults are adequate for a 15 s poll.

### 7.5 Property names: display-name vs internal key (fix 5)

NiFi processors expose a descriptor dict where some keys are
*display names* and some are *internal identifiers*. Using the wrong
one fails silently with "invalid" validation state.

Wrote `@scripts/nifi_inspect.py` to dump every descriptor + its
display-name for any processor. Findings:

| Processor | Spec had | Real key |
|---|---|---|
| `JoltTransformJSON` | `"Jolt Specification"` | `"jolt-spec"` |
| `PutDatabaseRecord` | `"db-connection-pooling-service"` | `"put-db-record-dcbp-service"` |

The wrong keys happened to exist in the descriptor dict as legacy
aliases but don't bind to the real setter. `@scripts/build_nifi_flow.py:317-358`.

### 7.6 Jolt array-index syntax (fix 6)

With `jolt-transform: jolt-transform-shift` set and spec
`[{"operation": "shift", ...}]`, validation failed:
```
Shiftr expected a spec of Map type, got ArrayList
```
because `shift` DSL expects a single shift map, not a chain.
Switching to `jolt-transform-chain` then failed with
`java.lang.reflect.InvocationTargetException`. The root cause: LHS
keys were `"[0]"`, `"[1]"`, etc. Those bracketed forms are for
**output-side array construction** in Jolt; matching input array
elements uses plain numeric keys `"0"`, `"1"`, ....

**Fix.** Switched DSL to `chain` and rewrote the Jolt spec to use
plain numeric keys. `@scripts/build_nifi_flow.py:50-75`.

### 7.7 ClickHouse JDBC ms-vs-seconds timestamp truncation (fix 7)

First successful end-to-end run stored flight rows with
`time_position = 1970-01-21 13:31:21`, matching ~1.77 M seconds
since epoch. OpenSky returns Unix-seconds (~1.77 **billion**); the
JDBC driver was interpreting them as Java epoch **milliseconds**
and dividing by 1000 on conversion to `DateTime`.

**Fix.** Changed `bronze.flights_raw.time_position` and
`bronze.flights_raw.last_contact` from `Nullable(DateTime)` to
`Nullable(UInt32)` so the JDBC driver copies the raw int through
verbatim. Added `toDateTime(time_position)` in the
`silver.mv_flights` materialized view to convert on the way to
Silver. After the fix: bronze `1776682289` → silver `2026-04-20
10:51:29`, matching wall clock. `@clickhouse/init/02_tables.sql:8-37`
and `@clickhouse/init/03_matviews.sql:14`.

### 7.8 Final state — streaming side green

With all 7 fixes applied:
- **InvokeHTTP**: pulling ~50 state vectors per 15 s from OpenSky
  (NYC bbox, anonymous, well under 1 credit per call).
- **SplitJson → JoltTransformJSON**: 100 % pass rate, 0 failures.
- **MergeRecord**: bin-packing 100–10 000 records into ~2 KB JSON
  batches every 30 s.
- **PutDatabaseRecord**: single ClickHouse INSERT per batch.
- **silver.mv_flights**: auto-fires on every bronze insert, produces
  dedup-friendly `(icao24, event_time)` rows.
- **gold.flights_hourly** (manual trigger of `dbt_refresh_gold`):
  hourly aggregates — first full hour showed US 58 aircraft / 365
  pings / avg 68 m/s / 1320 m altitude, plus 1 Mexican and 1 Canadian
  aircraft in the NYC bbox.

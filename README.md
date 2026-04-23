# Mini-Project: Global Logistics Medallion Pipeline

A hybrid analytics platform that unifies two live public data sources into a
ClickHouse Medallion warehouse (Bronze / Silver / Gold):

- **Realtime / stream** — OpenSky Network live flights over the NYC bounding box
  (`https://opensky-network.org/api/states/all`), ingested by **Apache NiFi**.
- **Batch** — NYC TLC Yellow Taxi Parquet (`d37ci6vzurychx.cloudfront.net/trip-data`),
  orchestrated by **Apache Airflow** and transformed by **dbt**.

All layers live in **ClickHouse 24.x** with explicit partitioning, idempotent
table engines, and materialized-view-driven Bronze→Silver promotion.

> **Further reading**
> - `@docs/BUILD_NOTES.md` — chronological log of what was built, bugs encountered, and fixes applied during the live run.
> - `@docs/DATA_MODEL.md` — exact filter rules applied at each Medallion layer plus a catalog of every Gold table and its business meaning.
> - `@docs/HARDENING.md` — Security / Scalability / Reliability / Performance audit with pass-fail on every item.
> - `@docs/REPRODUCIBILITY_TEST.md` — results of the 3× nuke-rebuild reproducibility run.

---

## 1. Quick Start

```powershell
# 1. Create your .env from the template and fill in passwords / Fernet key.
Copy-Item .env.example .env

# Generate a Fernet key:
docker run --rm python:3.11-slim python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
# Paste the output into AIRFLOW_FERNET_KEY in .env.

# 2. Boot everything.
docker-compose up -d --build

# 3. Open the UIs
#    Airflow    http://localhost:8081   (admin / admin by default)
#    NiFi       http://localhost:8090/nifi
#    ClickHouse http://localhost:8123   (HTTP)  or  clickhouse-client on :9000
```

The **nuke test** (required by the hand-off checklist):

```powershell
docker-compose down -v
docker-compose up -d --build
```

On a clean volume:
1. ClickHouse runs the init SQL → creates `bronze`, `silver`, `gold` databases and the materialized view.
2. Airflow scheduler picks up `tlc_batch` DAG (unpaused by default) → downloads the pinned TLC month → loads `bronze.taxi_raw` → `dbt build` populates `silver.taxi_trips` and `gold.taxi_daily`.
3. Once you import the NiFi flow (see §4), OpenSky state vectors stream into `bronze.flights_raw`; the materialized view promotes them into `silver.flights`; hourly `dbt_refresh_gold` DAG builds `gold.flights_hourly`.

---

## 2. Architecture — Bronze → Silver → Gold

```
            ┌──────────────────────┐        ┌──────────────────────┐
  STREAM →  │ OpenSky /states/all  │        │  NYC TLC Parquet     │  ← BATCH
            │  (NYC bbox, 15s)     │        │  (CloudFront public) │
            └──────────┬───────────┘        └──────────┬───────────┘
                       │ NiFi                          │ Airflow PythonOperator
                       │ InvokeHTTP → SplitJson        │ requests streaming download
                       │ → JoltTransform → MergeRecord │ pyarrow row-group streaming
                       │ → PutDatabaseRecord (JDBC)    │ clickhouse_connect.insert
                       ▼                               ▼
            ╔═══════════════════════════════════════════════════════╗
            ║  BRONZE   (ReplacingMergeTree, partitioned by month)  ║
            ║  bronze.flights_raw        bronze.taxi_raw            ║
            ╚═══════════════════════════════════════════════════════╝
                       │ Materialized View (auto)     │ dbt silver model
                       ▼                               ▼
            ╔═══════════════════════════════════════════════════════╗
            ║  SILVER  (typed, null-filtered, deduped)              ║
            ║  silver.flights            silver.taxi_trips          ║
            ╚═══════════════════════════════════════════════════════╝
                                         │ dbt gold models (hourly)
                                         ▼
            ╔═══════════════════════════════════════════════════════╗
            ║  GOLD   (BI-ready aggregates, partitioned by YYYYMM)  ║
            ║  gold.flights_hourly       gold.taxi_daily            ║
            ╚═══════════════════════════════════════════════════════╝
```

The two domains are intentionally both **NYC-centric** so Gold models can
cross-join airport arrival pressure (JFK / LGA corridor flights) with taxi demand.

---

## 3. Repository Layout

```
.
├── docker-compose.yml        # full stack, one-command boot
├── .env.example              # copy to .env, fill in secrets
├── requirements.txt          # local dev / pytest deps
├── clickhouse/
│   ├── init/                 # 01_databases, 02_tables, 03_matviews (IF NOT EXISTS)
│   └── config.d/
├── pipeline/                 # modular Python package (extract / transform / load)
│   ├── config.py             # pydantic-settings, reads .env
│   ├── logging_setup.py      # structured logger (timestamps + levels, no print)
│   ├── extract.py            # live TLC download, chunked streaming
│   ├── transform.py          # pyarrow row-group iteration + schema casts
│   └── load.py               # idempotent ClickHouse inserts (drop-partition + stream)
├── airflow/
│   ├── Dockerfile            # pinned apache/airflow:2.9.3-python3.11
│   ├── requirements.txt      # pinned clickhouse-connect, pyarrow, dbt-clickhouse
│   └── dags/
│       ├── tlc_batch_dag.py        # monthly: extract → load → dbt build
│       └── dbt_refresh_dag.py      # hourly: dbt build tag:silver+ tag:gold+
├── nifi/
│   ├── Dockerfile            # nifi 1.27 + ClickHouse JDBC jar baked in
│   └── flows/README.md       # processor-by-processor spec to import in the UI
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml          # env-driven, no secrets
│   └── models/
│       ├── silver/           # silver_taxi_trips.sql + sources.yml + schema.yml
│       └── gold/             # gold_taxi_daily.sql, gold_flights_hourly.sql
├── tests/                    # pytest unit tests for the pipeline package
└── data/                     # gitignored; runtime TLC downloads land here
```

---

## 4. NiFi Flow Import

The NiFi flow is kept as a human-readable **spec** (see
`@nifi/flows/README.md`) instead of a binary `flow.xml.gz` so you can see
exactly which processors / properties make the realtime path work. On
first boot:

1. Open http://localhost:8090/nifi
2. Build the flow by following `nifi/flows/README.md` — six processors
   (`InvokeHTTP` → `SplitJson` → `JoltTransformJSON` → `MergeRecord` →
   `PutDatabaseRecord`, plus a `RetryFlowFile` for 429 handling).
3. Add a `DBCPConnectionPool` controller service with:
   - Database Connection URL: `jdbc:clickhouse://clickhouse:8123/bronze`
   - Driver Class: `com.clickhouse.jdbc.ClickHouseDriver`
   - Driver Locations: `/opt/nifi/nifi-current/jdbc-drivers/clickhouse-jdbc.jar`
   - User / Password: from `.env` (`CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD`)
4. Start the processor group.

---

## 5. Rate-Limit Strategy (OpenSky)

OpenSky enforces per-IP credit quotas that tightened sharply in 2024. As
of this build the anonymous tier is roughly **one `/states/all` call per
minute** with short 15-minute IP-bans if you burst.

| Caller | Safe poll interval | Daily credits (approx) |
|---|---|---|
| Anonymous              | **60 s** | ~100  |
| Registered (free)      | 15 s     | ~4,000 |

This flow polls every **60 s** (`@scripts/build_nifi_flow.py:335`) —
comfortably inside the anonymous budget. If you run multiple rebuilds
back-to-back (e.g. a 3× nuke-test) you *will* see temporary 429s, and
NiFi's `InvokeHTTP` correctly auto-terminates them to `No Retry` so the
flow doesn't crash — it just pauses producing rows until OpenSky cools
off (~15 min).

Symptoms of being throttled:
- `bronze.flights_raw` row count stays at 0
- `OS_InvokeHTTP` shows `tasks > 0` but `bytesOut = 0` in NiFi status
- No bulletins, no DLQ entries (by design — 429 is expected noise)

To raise the ceiling, register a free account at
https://opensky-network.org/ and add Basic-Auth properties to the
`InvokeHTTP` processor (or fill `OPENSKY_USER` / `OPENSKY_PASS` in
`.env` and extend the builder script).

---

## 6. Phase 1–5 Hardening — Where Each Item Lives

| Phase | Requirement | Implementation |
|---|---|---|
| **1 Arch** | Idempotency | `ReplacingMergeTree` bronze tables + `ALTER TABLE ... DROP PARTITION` before reload in `@pipeline/load.py` |
| **1 Arch** | Memory efficiency | `pyarrow.ParquetFile.iter_batches` in `@pipeline/transform.py`; NiFi `MergeRecord` bins 10k records |
| **1 Arch** | Partitioning | `PARTITION BY toYYYYMM(...)` in every table; on-disk `year=/month=` folders |
| **1 Arch** | Modular design | `pipeline/{config,logging_setup,extract,transform,load}.py` — no monolith |
| **2 Env** | Dependency lock | `requirements.txt` + `airflow/requirements.txt` pinned; pinned Docker base images |
| **2 Env** | Secret scrub | `@.env.example` template, `.env` in `@.gitignore` |
| **2 Env** | Nuke test | `docker-compose down -v && up -d --build` — all init SQL uses `IF NOT EXISTS` |
| **2 Env** | Relative paths | `pathlib.Path(__file__).resolve().parent` in `@pipeline/config.py`; no absolute `C:\` paths |
| **3 Quality** | Schema enforcement | Explicit `toInt32/toFloat64/toDateTime` in `@dbt/models/silver/silver_taxi_trips.sql` + `_cast_to_target` in `@pipeline/transform.py` |
| **3 Quality** | Row reconciliation | `ReconciliationStats.log()` emits `Input: X \| Output: Y \| Dropped: Z` |
| **3 Quality** | Null handling | `_drop_null_keys` in transform, `WHERE ... IS NOT NULL` in silver models, `ifNull(...)` defaults |
| **4 Reliability** | Logging > print | `@pipeline/logging_setup.py` with timestamp + level; zero `print()` calls |
| **4 Reliability** | Error handling | `clickhouse_client()` context manager + `try/except/log.exception`; Airflow `retries=3` |
| **4 Reliability** | Code-review sweep | Run an AI review on `pipeline/`, `dbt/models/`, `airflow/dags/` before hand-off |
| **5 Hand-off** | `.env.example` | `@.env.example` with every variable documented |
| **5 Hand-off** | README | This file |

---

## 7. Scalability Notes

- **ClickHouse** — chosen for columnar compression + partition pruning;
  `url()` / `s3()` table functions can replace Python load entirely for
  very large batch files (zero-copy, no driver round-trips).
- **NiFi** — provides backpressure and bin-packing (`MergeRecord` 10k
  records/FlowFile) so we issue one large INSERT instead of thousands of
  tiny ones. Survives OpenSky 429s via `RetryFlowFile`.
- **Airflow** — declarative retries, XCom for reconciliation metrics,
  schedule-as-code for monthly backfills and hourly gold refreshes.
- **dbt** — SQL-only transformations live next to their tests in
  `schema.yml`, giving free lineage and `dbt build` gates models on their
  own tests.
- **PyArrow** — streams row-groups so a 500 MB Parquet never exceeds
  ~200 MB of RAM regardless of laptop spec.

---

## 8. Running Tests

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pytest -q
```

Covers schema-casting, null-key dropping, reconciliation accounting,
and config path correctness.

---

## 9. Useful Queries

```sql
-- Bronze counts
SELECT count() FROM bronze.flights_raw;
SELECT count(), min(tpep_pickup_datetime), max(tpep_pickup_datetime) FROM bronze.taxi_raw;

-- Silver counts (MV populated automatically from Bronze)
SELECT count() FROM silver.flights;
SELECT count() FROM silver.taxi_trips;

-- Gold: top 10 pickup zones by revenue
SELECT pu_location_id, sum(total_revenue) AS rev
FROM gold.taxi_daily
GROUP BY pu_location_id
ORDER BY rev DESC
LIMIT 10;

-- Gold: hourly flight density over NYC bbox
SELECT event_hour, unique_aircraft, state_vectors
FROM gold.flights_hourly
ORDER BY event_hour DESC
LIMIT 24;
```

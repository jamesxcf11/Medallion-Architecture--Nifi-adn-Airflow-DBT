# NiFi Flow: OpenSky → ClickHouse Bronze

This directory documents the NiFi flow the project expects. There are
two ways to install it:

**Option A — Automated (recommended).** Run the programmatic builder:

```powershell
docker cp scripts\build_nifi_flow.py medallion_airflow_scheduler:/tmp/build_nifi_flow.py
docker exec medallion_airflow_scheduler python /tmp/build_nifi_flow.py
```

The script talks to the NiFi 1.27 REST API, creates the 3 controller
services + 5 processors + 4 connections, enables and starts everything.
Rows land in `bronze.flights_raw` within ~30 s. The script is idempotent
(re-running wipes any previous `OS_*` / `CH_*` components first).

**Option B — Manual.** Open http://localhost:8090/nifi and click together
the flow below. Useful if you want to see each processor's configuration
choice on-screen.

## Flow Overview

```
InvokeHTTP  →  EvaluateJsonPath  →  SplitJson  →  JoltTransformJSON  →  MergeRecord  →  PutDatabaseRecord
 (every 15s)   (extract .states)   (one/state)   (array→object map)   (bin 10k recs)   (ClickHouse JDBC)
                                                                            │
                                                                            └─(failure)→ PutDatabaseRecord → bronze.ingest_errors
```

## Processor Configuration

### 1. `InvokeHTTP`
| Property | Value |
|---|---|
| HTTP Method | `GET` |
| URL | `https://opensky-network.org/api/states/all?lamin=${OPENSKY_BBOX_LAMIN}&lamax=${OPENSKY_BBOX_LAMAX}&lomin=${OPENSKY_BBOX_LOMIN}&lomax=${OPENSKY_BBOX_LOMAX}` |
| Connection Timeout | `30 sec` |
| Read Timeout | `60 sec` |
| Run Schedule | `15 sec` |
| Penalty Duration | `60 sec` |
| Yield Duration | `30 sec` |

Route relationships:
- `Response` → next processor
- `Failure / Retry / No Retry` → `RetryFlowFile` (exp. backoff 30s → 60s → 120s) → `InvokeHTTP` input
- After 5 retries → `PutDatabaseRecord` to `bronze.ingest_errors`

### 2. `SplitJson`
| Property | Value |
|---|---|
| JsonPath Expression | `$.states` |

Splits the `states` array into one FlowFile per aircraft state vector.

### 3. `JoltTransformJSON`
Converts OpenSky's positional array (index-based) into a named object
matching `bronze.flights_raw`. Jolt spec:

```json
[{
  "operation": "shift",
  "spec": {
    "[0]": "icao24",
    "[1]": "callsign",
    "[2]": "origin_country",
    "[3]": "time_position",
    "[4]": "last_contact",
    "[5]": "longitude",
    "[6]": "latitude",
    "[7]": "baro_altitude",
    "[8]": "on_ground",
    "[9]": "velocity",
    "[10]": "true_track",
    "[11]": "vertical_rate",
    "[13]": "geo_altitude",
    "[14]": "squawk",
    "[15]": "spi",
    "[16]": "position_source"
  }
}]
```

### 4. `MergeRecord`
| Property | Value |
|---|---|
| Record Reader | `JsonTreeReader` |
| Record Writer | `JsonRecordSetWriter` |
| Merge Strategy | `Bin-Packing Algorithm` |
| Minimum Number of Records | `1000` |
| Maximum Number of Records | `10000` |
| Max Bin Age | `30 sec` |

Critical for ClickHouse throughput: a single INSERT of 10k rows beats 10k
one-row INSERTs by orders of magnitude.

### 5. `PutDatabaseRecord`
| Property | Value |
|---|---|
| Record Reader | `JsonTreeReader` |
| Database Type | `Generic` |
| Statement Type | `INSERT` |
| Schema Name | `bronze` |
| Table Name | `flights_raw` |
| Translate Field Names | `false` |

Uses a `DBCPConnectionPool` controller service pointed at
`jdbc:clickhouse://clickhouse:8123/bronze` with the JDBC jar at
`/opt/nifi/nifi-current/jdbc-drivers/clickhouse-jdbc.jar`.

## Rate-Limit Strategy

OpenSky anonymous: 400 credits/day, bounding-box queries = 1 credit.
At 15s polling → 5,760 calls/day theoretical max but the bbox keeps each
call to 1 credit, and the retry+backoff prevents credit burn during 429s.
Documented math is in the project `README.md`.

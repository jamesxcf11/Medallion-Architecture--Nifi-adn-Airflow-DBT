"""Idempotent NiFi flow builder — OpenSky -> ClickHouse Bronze.

Builds the 5-processor realtime flow documented in nifi/flows/README.md
directly via the NiFi 1.27 REST API. Running this against a fresh NiFi
instance gives you a running pipeline in ~30 seconds without any UI
clicks.

Required env (reads from the caller's environment; pass via docker -e
or a .env file loader):
- NIFI_URL                (default: http://nifi:8090/nifi-api)
- CLICKHOUSE_USER
- CLICKHOUSE_PASSWORD
- OPENSKY_BBOX_LAMIN/LAMAX/LOMIN/LOMAX (default: NYC bbox)

Idempotency: before creating anything, the script deletes any existing
processor / controller-service at the root process group level whose
name starts with 'OS_' or 'CH_' (our naming convention). Safe to re-run.
"""
from __future__ import annotations

import json
import os
import sys
import time
import uuid
from typing import Any

import requests

# ---------------------------------------------------------------------------
NIFI = os.environ.get("NIFI_URL", "http://nifi:8090/nifi-api").rstrip("/")
CLIENT_ID = str(uuid.uuid4())
HEADERS = {"Content-Type": "application/json"}

CH_USER = os.environ["CLICKHOUSE_USER"]
CH_PASS = os.environ["CLICKHOUSE_PASSWORD"]
BBOX = {
    "lamin": os.environ.get("OPENSKY_BBOX_LAMIN", "40.5"),
    "lamax": os.environ.get("OPENSKY_BBOX_LAMAX", "41.0"),
    "lomin": os.environ.get("OPENSKY_BBOX_LOMIN", "-74.3"),
    "lomax": os.environ.get("OPENSKY_BBOX_LOMAX", "-73.7"),
}
OPENSKY_URL = (
    "https://opensky-network.org/api/states/all"
    f"?lamin={BBOX['lamin']}&lamax={BBOX['lamax']}"
    f"&lomin={BBOX['lomin']}&lomax={BBOX['lomax']}"
)
JDBC_JAR = "/opt/nifi/nifi-current/jdbc-drivers/clickhouse-jdbc.jar"

# Jolt `shift` matches array-input positions with plain numeric keys
# ("0", "1", ...), NOT bracketed form ("[0]") which is only for building
# output arrays. OpenSky `/states/all` returns a 17-element array per
# aircraft; we promote the interesting elements into named fields that
# match the `bronze.flights_raw` DDL.
JOLT_SPEC = json.dumps([{
    "operation": "shift",
    "spec": {
        "0": "icao24",
        "1": "callsign",
        "2": "origin_country",
        "3": "time_position",
        "4": "last_contact",
        "5": "longitude",
        "6": "latitude",
        "7": "baro_altitude",
        "8": "on_ground",
        "9": "velocity",
        "10": "true_track",
        "11": "vertical_rate",
        "13": "geo_altitude",
        "14": "squawk",
        "15": "spi",
        "16": "position_source",
    },
}])


# ---------------------------------------------------------------------------
def api(method: str, path: str, **kw) -> Any:
    url = f"{NIFI}{path}"
    r = requests.request(method, url, headers=HEADERS, timeout=30, **kw)
    if not r.ok:
        sys.stderr.write(f"{method} {path} -> {r.status_code}\n{r.text}\n")
        r.raise_for_status()
    return r.json() if r.text else {}


def revision(version: int = 0) -> dict:
    return {"version": version, "clientId": CLIENT_ID}


def root_pg_id() -> str:
    return api("GET", "/flow/process-groups/root")["processGroupFlow"]["id"]


# ---------------------------------------------------------------------------
def wipe_existing(pg_id: str) -> None:
    """Delete previous OS_* / CH_* components so the script is idempotent.

    Order matters: stop processors first so queues drain / become empty,
    then delete connections (can't delete a processor that's still a
    connection endpoint), then delete the processors themselves, finally
    disable + delete controller services.
    """
    flow = api("GET", f"/flow/process-groups/{pg_id}")["processGroupFlow"]["flow"]

    targets = [p for p in flow.get("processors", [])
               if p["component"]["name"].startswith(("OS_", "CH_"))]

    # 1. Stop all matching processors.
    for p in targets:
        pid = p["id"]
        ver = p["revision"]["version"]
        try:
            api(
                "PUT", f"/processors/{pid}/run-status",
                json={"revision": {"version": ver, "clientId": CLIENT_ID},
                      "state": "STOPPED"},
            )
        except requests.HTTPError:
            pass

    # 2. Empty + delete connections touching our processors.
    for c in flow.get("connections", []):
        src = c["component"]["source"].get("name", "")
        dst = c["component"]["destination"].get("name", "")
        n = c["component"].get("name") or ""
        if (n.startswith(("OS_", "CH_"))
                or src.startswith(("OS_", "CH_"))
                or dst.startswith(("OS_", "CH_"))):
            cid = c["id"]
            # Drop any flowfiles sitting in the queue first.
            try:
                req = api("POST", f"/flowfile-queues/{cid}/drop-requests", json={})
                time.sleep(0.5)
                api("DELETE", f"/flowfile-queues/{cid}/drop-requests/{req['dropRequest']['id']}")
            except requests.HTTPError:
                pass
            cur = api("GET", f"/connections/{cid}")
            api(
                "DELETE",
                f"/connections/{cid}?version={cur['revision']['version']}"
                f"&clientId={CLIENT_ID}",
            )

    # 3. Now delete the processors.
    for p in targets:
        pid = p["id"]
        cur = api("GET", f"/processors/{pid}")
        api(
            "DELETE",
            f"/processors/{pid}?version={cur['revision']['version']}"
            f"&clientId={CLIENT_ID}",
        )

    # Disable + delete controller services.
    for cs in api("GET", f"/flow/process-groups/{pg_id}/controller-services")\
            .get("controllerServices", []):
        name = cs["component"]["name"]
        if name.startswith(("OS_", "CH_")):
            sid = cs["id"]
            ver = cs["revision"]["version"]
            try:
                api(
                    "PUT", f"/controller-services/{sid}/run-status",
                    json={"revision": {"version": ver, "clientId": CLIENT_ID},
                          "state": "DISABLED"},
                )
                # Wait for DISABLED state before deleting.
                for _ in range(20):
                    cur = api("GET", f"/controller-services/{sid}")
                    if cur["component"]["state"] == "DISABLED":
                        break
                    time.sleep(0.5)
            except requests.HTTPError:
                pass
            cur = api("GET", f"/controller-services/{sid}")
            api(
                "DELETE",
                f"/controller-services/{sid}?version={cur['revision']['version']}"
                f"&clientId={CLIENT_ID}",
            )


# ---------------------------------------------------------------------------
def create_cs(pg_id: str, name: str, ctype: str, props: dict) -> str:
    body = {
        "revision": revision(),
        "component": {"name": name, "type": ctype, "properties": props},
    }
    res = api("POST", f"/process-groups/{pg_id}/controller-services", json=body)
    return res["id"]


def enable_cs(sid: str) -> None:
    cur = api("GET", f"/controller-services/{sid}")
    api(
        "PUT", f"/controller-services/{sid}/run-status",
        json={"revision": {"version": cur["revision"]["version"],
                           "clientId": CLIENT_ID},
              "state": "ENABLED"},
    )
    for _ in range(120):
        cur = api("GET", f"/controller-services/{sid}")
        state = cur["component"]["state"]
        if state == "ENABLED":
            return
        if state == "DISABLED":
            errs = cur["component"].get("validationErrors") or []
            raise RuntimeError(
                f"Controller service {cur['component']['name']} stuck DISABLED; "
                f"validationErrors={errs}"
            )
        time.sleep(1.0)
    raise RuntimeError(
        f"Controller service {sid} failed to enable within 120s "
        f"(last state={cur['component']['state']})"
    )


def create_proc(
    pg_id: str,
    name: str,
    ptype: str,
    props: dict,
    x: int,
    y: int,
    auto_term: list[str] | None = None,
    scheduling_period: str | None = None,
) -> str:
    config: dict[str, Any] = {"properties": props}
    if auto_term:
        config["autoTerminatedRelationships"] = auto_term
    if scheduling_period:
        config["schedulingPeriod"] = scheduling_period
        config["schedulingStrategy"] = "TIMER_DRIVEN"
    body = {
        "revision": revision(),
        "component": {
            "name": name,
            "type": ptype,
            "position": {"x": x, "y": y},
            "config": config,
        },
    }
    res = api("POST", f"/process-groups/{pg_id}/processors", json=body)
    return res["id"]


def connect(pg_id: str, src_id: str, dst_id: str, relationships: list[str]) -> None:
    body = {
        "revision": revision(),
        "component": {
            "source": {"id": src_id, "groupId": pg_id, "type": "PROCESSOR"},
            "destination": {"id": dst_id, "groupId": pg_id, "type": "PROCESSOR"},
            "selectedRelationships": relationships,
            "backPressureObjectThreshold": 10000,
            "backPressureDataSizeThreshold": "1 GB",
        },
    }
    api("POST", f"/process-groups/{pg_id}/connections", json=body)


def start_proc(pid: str) -> None:
    cur = api("GET", f"/processors/{pid}")
    api(
        "PUT", f"/processors/{pid}/run-status",
        json={"revision": {"version": cur["revision"]["version"],
                           "clientId": CLIENT_ID},
              "state": "RUNNING"},
    )


# ---------------------------------------------------------------------------
def main() -> None:
    print(f"Targeting NiFi at {NIFI}")
    print(f"OpenSky URL: {OPENSKY_URL}")
    pg = root_pg_id()
    print(f"Root process group: {pg}")

    print("Wiping any previous OS_*/CH_* components ...")
    wipe_existing(pg)

    # --- Controller services -------------------------------------------------
    print("Creating controller services ...")
    dbcp = create_cs(
        pg, "CH_DBCPConnectionPool",
        "org.apache.nifi.dbcp.DBCPConnectionPool",
        {
            "Database Connection URL": "jdbc:clickhouse://clickhouse:8123/bronze",
            "Database Driver Class Name": "com.clickhouse.jdbc.ClickHouseDriver",
            "database-driver-locations": JDBC_JAR,
            "Database User": CH_USER,
            "Password": CH_PASS,
        },
    )
    reader = create_cs(
        pg, "CH_JsonTreeReader",
        "org.apache.nifi.json.JsonTreeReader",
        {"schema-access-strategy": "infer-schema"},
    )
    writer = create_cs(
        pg, "CH_JsonRecordSetWriter",
        "org.apache.nifi.json.JsonRecordSetWriter",
        {
            "Schema Write Strategy": "no-schema",
            "schema-access-strategy": "inherit-record-schema",
        },
    )

    print("Enabling controller services ...")
    for sid in (dbcp, reader, writer):
        enable_cs(sid)

    # --- Processors ----------------------------------------------------------
    print("Creating processors ...")
    # NOTE: Penalty / Yield durations are processor-level settings, NOT
    # InvokeHTTP properties. Any unknown key here is treated as a
    # dynamic HTTP request header, which fails with 0x20 char errors.
    invoke = create_proc(
        pg, "OS_InvokeHTTP",
        "org.apache.nifi.processors.standard.InvokeHTTP",
        {
            "HTTP Method": "GET",
            "Remote URL": OPENSKY_URL,
            "Connection Timeout": "30 sec",
            "Read Timeout": "60 sec",
        },
        x=0, y=0,
        # OpenSky's anonymous free tier tightened in 2024: it throttles to
        # roughly one state-vector call per minute from a single IP and
        # bans for ~15 min on burst. Register for a free OpenSky account
        # (see README) and add Basic-Auth properties if you need tighter
        # polling. 60 sec stays comfortably inside the anonymous window.
        scheduling_period="60 sec",
        # "No Retry" = 4xx (incl. 429). We auto-term to drop silently
        # rather than spam the DLQ; 429s are expected background noise
        # on the anonymous tier. Real 5xx goes to "Retry" and is also
        # auto-termed because NiFi retries inside the processor.
        auto_term=["Original", "Failure", "Retry", "No Retry"],
    )
    split = create_proc(
        pg, "OS_SplitJson",
        "org.apache.nifi.processors.standard.SplitJson",
        {"JsonPath Expression": "$.states"},
        x=300, y=0,
        auto_term=["original", "failure"],
    )
    # NiFi 1.27 JoltTransformJSON uses internal key `jolt-spec`, NOT the
    # display name "Jolt Specification" (the latter is a legacy alias
    # that doesn't validate).
    # Use `chain` DSL because our spec is a list of operations.
    # `shift` DSL would require just the inner shift map, not a list.
    jolt = create_proc(
        pg, "OS_JoltTransformJSON",
        "org.apache.nifi.processors.standard.JoltTransformJSON",
        {
            "jolt-transform": "jolt-transform-chain",
            "jolt-spec": JOLT_SPEC,
        },
        x=600, y=0,
        auto_term=["failure"],
    )
    merge = create_proc(
        pg, "OS_MergeRecord",
        "org.apache.nifi.processors.standard.MergeRecord",
        {
            "record-reader": reader,
            "record-writer": writer,
            "merge-strategy": "Bin-Packing Algorithm",
            "min-records": "100",
            "max-records": "10000",
            "max-bin-age": "30 sec",
        },
        x=900, y=0,
        auto_term=["original", "failure"],
    )
    # NiFi 1.27 PutDatabaseRecord uses `put-db-record-dcbp-service` for
    # the connection pool reference, NOT `db-connection-pooling-service`
    # (which exists as a descriptor alias but does not bind properly).
    put_db = create_proc(
        pg, "OS_PutDatabaseRecord",
        "org.apache.nifi.processors.standard.PutDatabaseRecord",
        {
            "put-db-record-record-reader": reader,
            "put-db-record-dcbp-service": dbcp,
            "db-type": "Generic",
            "put-db-record-statement-type": "INSERT",
            "put-db-record-schema-name": "bronze",
            "put-db-record-table-name": "flights_raw",
            "put-db-record-translate-field-names": "false",
            "put-db-record-unmatched-field-behavior": "Ignore Unmatched Fields",
            "put-db-record-quoted-identifiers": "false",
            "put-db-record-quoted-table-identifiers": "false",
        },
        x=1200, y=0,
        auto_term=["success", "failure", "retry"],
    )

    # --- Wiring --------------------------------------------------------------
    print("Connecting processors ...")
    connect(pg, invoke, split,  ["Response"])
    connect(pg, split,  jolt,   ["split"])
    connect(pg, jolt,   merge,  ["success"])
    connect(pg, merge,  put_db, ["merged"])

    # --- Start ---------------------------------------------------------------
    print("Starting processors ...")
    for pid in (invoke, split, jolt, merge, put_db):
        start_proc(pid)

    print("\nFlow built and running. Check http://localhost:8090/nifi")
    print("Expect rows in bronze.flights_raw within ~30 seconds.")


if __name__ == "__main__":
    main()

"""Monthly NYC TLC Yellow Taxi batch pipeline.

Flow: extract (live CloudFront) -> load (ClickHouse bronze, idempotent)
      -> dbt build (silver + gold).

Idempotent: safe to re-run any schedule or triggered instance. Each run
drops and reloads the ``TLC_MONTH`` partition before inserting.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from pipeline.config import settings
from pipeline.extract import download_tlc_month
from pipeline.load import clickhouse_client, load_taxi_month
from pipeline.logging_setup import get_logger

log = get_logger(__name__)


DEFAULT_ARGS = {
    "owner": "data-eng",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "depends_on_past": False,
    "email_on_failure": False,
}


def _healthcheck(**_ctx) -> dict:
    """Heartbeat: verify ClickHouse is reachable and Bronze tables exist
    before we waste time downloading the parquet. Fails fast on bad config."""
    expected = ("bronze.taxi_raw", "bronze.ingest_errors")
    with clickhouse_client() as client:
        version = client.command("SELECT version()")
        rows = client.query(
            "SELECT database || '.' || name AS tbl "
            "FROM system.tables WHERE database='bronze'"
        ).result_rows
        present = {r[0] for r in rows}
        missing = [t for t in expected if t not in present]
        if missing:
            raise RuntimeError(f"Bronze tables missing: {missing}. Re-run init SQL.")
    log.info("Healthcheck OK: ClickHouse %s, bronze tables present: %s", version, expected)
    return {"clickhouse_version": str(version), "tables_present": list(expected)}


def _extract(**_ctx) -> str:
    path = download_tlc_month()
    return str(path)


def _load(**ctx) -> dict:
    ti = ctx["ti"]
    path_str = ti.xcom_pull(task_ids="extract_tlc")
    if not path_str:
        raise RuntimeError("extract_tlc produced no path")
    stats = load_taxi_month(path_str if isinstance(path_str, str) else str(path_str))
    return {
        "input": stats.input_rows,
        "output": stats.output_rows,
        "dropped": stats.dropped_rows,
        "month": settings.TLC_MONTH,
    }


with DAG(
    dag_id="tlc_batch",
    description="Monthly NYC TLC Yellow Taxi ELT into ClickHouse Medallion.",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2024, 1, 1),
    schedule="@monthly",
    catchup=False,
    max_active_runs=1,
    tags=["medallion", "batch", "tlc"],
) as dag:

    healthcheck = PythonOperator(
        task_id="healthcheck",
        python_callable=_healthcheck,
        retries=5,
        retry_delay=timedelta(seconds=30),
    )

    extract_tlc = PythonOperator(
        task_id="extract_tlc",
        python_callable=_extract,
    )

    load_bronze = PythonOperator(
        task_id="load_bronze",
        python_callable=_load,
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            "cd /opt/airflow/dbt && "
            "dbt deps --no-use-colors && "
            "dbt build --no-use-colors --profiles-dir /opt/airflow/dbt"
        ),
    )

    healthcheck >> extract_tlc >> load_bronze >> dbt_build

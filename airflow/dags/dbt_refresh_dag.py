"""Hourly dbt refresh for the Silver/Gold layer.

Bronze flight data is continuously arriving from NiFi; silver.mv_flights
materializes on-insert but gold aggregates are batch-computed by dbt so
they don't thrash on every micro-insert.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator


DEFAULT_ARGS = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "depends_on_past": False,
}


with DAG(
    dag_id="dbt_refresh_gold",
    description="Hourly dbt build to refresh silver/gold aggregates.",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2024, 1, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    tags=["medallion", "dbt", "gold"],
) as dag:

    BashOperator(
        task_id="dbt_build",
        bash_command=(
            "cd /opt/airflow/dbt && "
            "dbt build --no-use-colors --profiles-dir /opt/airflow/dbt "
            "--select tag:gold+ tag:silver+"
        ),
    )

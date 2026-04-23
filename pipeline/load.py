"""Idempotent ClickHouse loaders.

Strategy for idempotency on re-runs:
1. ``bronze.taxi_raw`` is ``ReplacingMergeTree`` partitioned by ``source_month``.
2. Before loading a month, we drop its partition (``ALTER TABLE ... DROP PARTITION``).
3. We then stream insert in bounded batches; duplicates within the same run
   are eventually merged away by ClickHouse.

All DB operations are wrapped in try/except so task failures surface with
context instead of silently swallowing errors.
"""
from __future__ import annotations

import re
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

import clickhouse_connect
from clickhouse_connect.driver.client import Client

from pipeline.config import settings
from pipeline.logging_setup import get_logger
from pipeline.transform import ReconciliationStats, iter_cleaned_batches

log = get_logger(__name__)

# Whitelist for any identifier that we interpolate into a DDL statement.
# ClickHouse does not support parameterized table names in DDL, so we
# defend against SQL injection by validating the identifier matches a
# strict pattern: lowercase letters / digits / underscore, optional
# single-dot database prefix. Any caller-supplied table name that
# doesn't match is rejected before reaching the server.
_SAFE_IDENT = re.compile(r"^[a-z_][a-z0-9_]*(\.[a-z_][a-z0-9_]*)?$")


def _assert_safe_identifier(ident: str) -> None:
    if not _SAFE_IDENT.match(ident):
        raise ValueError(f"Unsafe SQL identifier rejected: {ident!r}")


@contextmanager
def clickhouse_client() -> Iterator[Client]:
    """Yield a configured ClickHouse client; always close on exit."""
    client: Client | None = None
    try:
        client = clickhouse_connect.get_client(
            host=settings.CLICKHOUSE_HOST,
            port=settings.CLICKHOUSE_HTTP_PORT,
            username=settings.CLICKHOUSE_USER,
            password=settings.CLICKHOUSE_PASSWORD,
        )
        yield client
    except Exception:
        log.exception("ClickHouse operation failed")
        raise
    finally:
        if client is not None:
            client.close()


def _drop_month_partition(client: Client, table: str, month: str) -> None:
    """Make the load idempotent by removing the month's partition first.

    The table name is validated against ``_SAFE_IDENT`` before being
    interpolated so that even if this function is ever called with
    caller-controlled input it cannot be used for SQL injection. The
    partition key itself is passed as a bound parameter.
    """
    _assert_safe_identifier(table)
    log.info("Dropping partition '%s' from %s for idempotent reload", month, table)
    client.command(
        f"ALTER TABLE {table} DROP PARTITION %(p)s",
        parameters={"p": month},
    )


def _emit_dlq_summary(client: Client, stats: ReconciliationStats, context: str) -> None:
    """Write a single summary row to ``bronze.ingest_errors`` so analysts
    can audit drop-rates without scanning Python logs. Row-level DLQ
    capture is avoided on purpose: at batch scale it would balloon the
    error table and pay no business dividend.
    """
    if stats.dropped_rows == 0:
        return
    client.insert(
        table="bronze.ingest_errors",
        data=[(
            context,
            "null_key_drop",
            f"input={stats.input_rows} output={stats.output_rows} dropped={stats.dropped_rows}",
            "",  # payload intentionally empty; individual rows not retained
        )],
        column_names=["source", "error_type", "error_detail", "payload"],
    )


def load_taxi_month(parquet_path: Path) -> ReconciliationStats:
    """Stream a TLC Parquet file into ``bronze.taxi_raw`` in bounded batches.

    Returns the cumulative reconciliation stats so the caller can log
    ``Input | Output | Dropped`` at task-completion time. Drop-count
    summary is also persisted to ``bronze.ingest_errors`` (DLQ).
    """
    month = settings.TLC_MONTH
    table = "bronze.taxi_raw"
    final_stats = ReconciliationStats()

    with clickhouse_client() as client:
        _drop_month_partition(client, table, month)

        for cleaned_batch, stats in iter_cleaned_batches(parquet_path):
            final_stats = stats
            if cleaned_batch.num_rows == 0:
                continue
            # Append source_month + ingested_at columns expected by the table.
            row_count = cleaned_batch.num_rows
            columns = cleaned_batch.column_names + ["source_month"]
            data = [cleaned_batch.column(c).to_pylist() for c in cleaned_batch.column_names]
            data.append([month] * row_count)
            client.insert(
                table=table,
                data=list(zip(*data)),
                column_names=columns,
            )
            log.debug("Inserted batch of %d rows into %s", row_count, table)

        _emit_dlq_summary(client, final_stats, context=f"{table}/{month}")

    final_stats.log(context=f"{table} / {month}")
    return final_stats

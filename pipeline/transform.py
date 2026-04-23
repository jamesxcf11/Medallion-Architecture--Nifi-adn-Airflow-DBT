"""Row-group streaming transformation with schema enforcement.

Used for the TLC batch path to:
* cast columns to explicit types (prevents ClickHouse DDL surprises),
* drop rows missing critical keys (pickup timestamp / location),
* log ``Input: X | Output: Y | Dropped: Z`` per row-group for observability.

Yields PyArrow ``RecordBatch`` objects so memory stays bounded regardless
of file size.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from pipeline.logging_setup import get_logger

log = get_logger(__name__)


# Target schema for bronze.taxi_raw. Keep in sync with 02_tables.sql.
_TARGET_SCHEMA = pa.schema(
    [
        ("VendorID", pa.int32()),
        ("tpep_pickup_datetime", pa.timestamp("s")),
        ("tpep_dropoff_datetime", pa.timestamp("s")),
        ("passenger_count", pa.int64()),
        ("trip_distance", pa.float64()),
        ("RatecodeID", pa.int64()),
        ("store_and_fwd_flag", pa.string()),
        ("PULocationID", pa.int32()),
        ("DOLocationID", pa.int32()),
        ("payment_type", pa.int64()),
        ("fare_amount", pa.float64()),
        ("extra", pa.float64()),
        ("mta_tax", pa.float64()),
        ("tip_amount", pa.float64()),
        ("tolls_amount", pa.float64()),
        ("improvement_surcharge", pa.float64()),
        ("total_amount", pa.float64()),
        ("congestion_surcharge", pa.float64()),
        ("airport_fee", pa.float64()),
    ]
)


@dataclass
class ReconciliationStats:
    input_rows: int = 0
    output_rows: int = 0
    dropped_rows: int = 0

    def log(self, context: str) -> None:
        log.info(
            "Reconciliation [%s] | Input: %d | Output: %d | Dropped: %d",
            context,
            self.input_rows,
            self.output_rows,
            self.dropped_rows,
        )


def _cast_to_target(batch: pa.RecordBatch) -> pa.RecordBatch:
    """Cast each column to the target type; missing columns are filled with nulls."""
    arrays = []
    for field in _TARGET_SCHEMA:
        if field.name in batch.schema.names:
            col = batch.column(field.name)
            arrays.append(col.cast(field.type, safe=False))
        else:
            arrays.append(pa.nulls(batch.num_rows, type=field.type))
    return pa.RecordBatch.from_arrays(arrays, schema=_TARGET_SCHEMA)


def _drop_null_keys(batch: pa.RecordBatch) -> pa.RecordBatch:
    """Drop rows where critical keys are null."""
    pickup = batch.column("tpep_pickup_datetime")
    pu_loc = batch.column("PULocationID")
    mask = pc.and_(pc.is_valid(pickup), pc.is_valid(pu_loc))
    return batch.filter(mask)


def iter_cleaned_batches(
    parquet_path: Path,
    batch_size: int = 100_000,
) -> Iterator[tuple[pa.RecordBatch, ReconciliationStats]]:
    """Yield (cleaned_batch, stats) tuples, row-group by row-group.

    ``stats`` is cumulative across all yields from this invocation so the
    caller can log a final reconciliation summary.
    """
    stats = ReconciliationStats()
    pf = pq.ParquetFile(parquet_path)
    log.info(
        "Opened Parquet: %s | row_groups=%d | total_rows=%d",
        parquet_path,
        pf.num_row_groups,
        pf.metadata.num_rows if pf.metadata else -1,
    )
    for batch in pf.iter_batches(batch_size=batch_size):
        stats.input_rows += batch.num_rows
        casted = _cast_to_target(batch)
        cleaned = _drop_null_keys(casted)
        stats.output_rows += cleaned.num_rows
        stats.dropped_rows += casted.num_rows - cleaned.num_rows
        yield cleaned, stats

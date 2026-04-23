"""Unit tests for pipeline.transform.

Focus:
* Schema casting forces explicit types (no silent type widening).
* Null-key rows are dropped and counted.
* Reconciliation stats always satisfy Input == Output + Dropped.
"""
from __future__ import annotations

from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pipeline.transform import iter_cleaned_batches


def _write_sample_parquet(tmp_path: Path) -> Path:
    table = pa.table(
        {
            "VendorID": pa.array([1, 2, None, 1], type=pa.int32()),
            "tpep_pickup_datetime": pa.array(
                [
                    datetime(2024, 1, 1, 10, 0),
                    datetime(2024, 1, 1, 11, 0),
                    None,  # will be dropped
                    datetime(2024, 1, 1, 12, 0),
                ],
                type=pa.timestamp("s"),
            ),
            "tpep_dropoff_datetime": pa.array(
                [
                    datetime(2024, 1, 1, 10, 10),
                    datetime(2024, 1, 1, 11, 15),
                    datetime(2024, 1, 1, 11, 20),
                    datetime(2024, 1, 1, 12, 30),
                ],
                type=pa.timestamp("s"),
            ),
            "passenger_count": pa.array([1, 2, 3, 4], type=pa.int64()),
            "trip_distance": pa.array([1.2, 3.4, 5.6, 7.8], type=pa.float64()),
            "PULocationID": pa.array([100, 101, 102, None], type=pa.int32()),
            "DOLocationID": pa.array([200, 201, 202, 203], type=pa.int32()),
            "fare_amount": pa.array([10.0, 20.0, 30.0, 40.0], type=pa.float64()),
            "total_amount": pa.array([12.0, 22.0, 33.0, 44.0], type=pa.float64()),
        }
    )
    path = tmp_path / "sample.parquet"
    pq.write_table(table, path)
    return path


def test_null_keys_dropped(tmp_path: Path) -> None:
    path = _write_sample_parquet(tmp_path)
    stats = None
    for _batch, s in iter_cleaned_batches(path, batch_size=10):
        stats = s
    assert stats is not None
    # 2 rows dropped: row 3 (null pickup) and row 4 (null PULocationID).
    assert stats.input_rows == 4
    assert stats.output_rows == 2
    assert stats.dropped_rows == 2
    assert stats.input_rows == stats.output_rows + stats.dropped_rows


def test_schema_is_enforced(tmp_path: Path) -> None:
    path = _write_sample_parquet(tmp_path)
    for batch, _ in iter_cleaned_batches(path, batch_size=10):
        assert batch.schema.field("VendorID").type == pa.int32()
        assert batch.schema.field("trip_distance").type == pa.float64()
        # Columns not in the source Parquet are materialized as typed nulls.
        assert batch.schema.field("airport_fee").type == pa.float64()
        break

"""Regression tests for the SQL-injection guard in `pipeline.load`.

The loader interpolates a table name into an ``ALTER TABLE ... DROP PARTITION``
statement because ClickHouse does not support bound parameters for DDL
identifiers. The interpolation is only safe because `_assert_safe_identifier`
validates the name first. These tests pin that contract.
"""
from __future__ import annotations

import pytest

from pipeline.load import _assert_safe_identifier


@pytest.mark.parametrize(
    "ident",
    [
        "bronze.taxi_raw",
        "silver",
        "silver.flights",
        "gold.taxi_daily",
        "a_b_c",
        "_private",
    ],
)
def test_accepts_safe_identifiers(ident: str) -> None:
    _assert_safe_identifier(ident)  # must not raise


@pytest.mark.parametrize(
    "ident",
    [
        "bronze.taxi_raw; DROP TABLE users",
        "bronze.taxi_raw--",
        "bronze taxi_raw",
        "Bronze.Taxi_Raw",              # case mismatch -> rejected
        "bronze..taxi_raw",
        ".taxi_raw",
        "taxi_raw.",
        "1bronze.taxi_raw",             # must not start with digit
        "bronze.taxi_raw UNION SELECT *",
        "' OR 1=1 --",
        "",
    ],
)
def test_rejects_unsafe_identifiers(ident: str) -> None:
    with pytest.raises(ValueError):
        _assert_safe_identifier(ident)

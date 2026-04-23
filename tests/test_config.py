"""Config sanity tests: URLs compose correctly, paths are relative."""
from __future__ import annotations

from pipeline.config import PROJECT_ROOT, settings


def test_tlc_url_composition() -> None:
    url = settings.tlc_parquet_url
    assert url.endswith(f"{settings.TLC_DATASET}_{settings.TLC_MONTH}.parquet")
    assert url.startswith("https://")


def test_local_path_is_partitioned_under_project_root() -> None:
    p = settings.tlc_local_path
    assert PROJECT_ROOT in p.parents
    year, month = settings.TLC_MONTH.split("-")
    assert f"year={year}" in p.parts
    assert f"month={month}" in p.parts

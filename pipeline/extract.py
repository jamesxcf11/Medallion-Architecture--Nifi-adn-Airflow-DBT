"""Live extraction from the NYC TLC public Parquet dataset.

Design notes:
* Streams the HTTP response to disk in chunks so RAM stays bounded even
  for 500MB+ monthly files.
* Target path is partitioned (``year=YYYY/month=MM``) on disk so future
  queries / backfills can scan a subset cheaply.
* Idempotent: a completed file is skipped unless ``force=True``.
"""
from __future__ import annotations

from pathlib import Path

import requests

from pipeline.config import settings
from pipeline.logging_setup import get_logger

log = get_logger(__name__)

_CHUNK_BYTES = 1024 * 1024  # 1 MiB


def download_tlc_month(force: bool = False) -> Path:
    """Download the pinned TLC month to the partitioned local path.

    Returns the local path. Streams in 1MiB chunks; never loads the whole
    file into memory.
    """
    url = settings.tlc_parquet_url
    target = settings.tlc_local_path
    target.parent.mkdir(parents=True, exist_ok=True)

    if target.exists() and not force:
        size_mb = target.stat().st_size / (1024 * 1024)
        log.info("TLC file already present (%.1f MB), skipping download: %s", size_mb, target)
        return target

    log.info("Downloading TLC Parquet: %s -> %s", url, target)
    tmp = target.with_suffix(target.suffix + ".part")
    bytes_written = 0
    with requests.get(url, stream=True, timeout=300) as resp:
        resp.raise_for_status()
        with tmp.open("wb") as fh:
            for chunk in resp.iter_content(chunk_size=_CHUNK_BYTES):
                if not chunk:
                    continue
                fh.write(chunk)
                bytes_written += len(chunk)
    tmp.replace(target)
    log.info("Downloaded %.1f MB", bytes_written / (1024 * 1024))
    return target

"""Central configuration. All values come from environment variables (.env).

No secrets are hardcoded. Paths are relative to the project root so the
code runs unchanged on any machine.
"""
from __future__ import annotations

from pathlib import Path

import os

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


# Project root = parent of this file's parent (pipeline/ -> project root).
PROJECT_ROOT: Path = Path(__file__).resolve().parent.parent

# Data dir is overridable via env so Airflow containers (which mount
# ./data at a different path) can redirect without touching code.
DATA_DIR: Path = Path(os.getenv("DATA_DIR", str(PROJECT_ROOT / "data")))


class Settings(BaseSettings):
    """Runtime settings, validated at import time."""

    model_config = SettingsConfigDict(
        env_file=str(PROJECT_ROOT / ".env"),
        env_file_encoding="utf-8",
        case_sensitive=True,
        extra="ignore",
    )

    # ClickHouse
    CLICKHOUSE_HOST: str = Field(default="clickhouse")
    CLICKHOUSE_HTTP_PORT: int = Field(default=8123)
    CLICKHOUSE_USER: str = Field(default="analytics")
    CLICKHOUSE_PASSWORD: str = Field(default="")
    CLICKHOUSE_DB: str = Field(default="bronze")

    # TLC batch
    TLC_DATASET: str = Field(default="yellow_tripdata")
    TLC_MONTH: str = Field(default="2024-01")
    TLC_BASE_URL: str = Field(
        default="https://d37ci6vzurychx.cloudfront.net/trip-data"
    )

    # OpenSky (used by a Python poller fallback / tests; NiFi handles prod stream)
    OPENSKY_USER: str = Field(default="")
    OPENSKY_PASS: str = Field(default="")
    OPENSKY_POLL_SECONDS: int = Field(default=15)
    OPENSKY_BBOX_LAMIN: float = Field(default=40.5)
    OPENSKY_BBOX_LAMAX: float = Field(default=41.0)
    OPENSKY_BBOX_LOMIN: float = Field(default=-74.3)
    OPENSKY_BBOX_LOMAX: float = Field(default=-73.7)

    @property
    def tlc_parquet_url(self) -> str:
        return f"{self.TLC_BASE_URL}/{self.TLC_DATASET}_{self.TLC_MONTH}.parquet"

    @property
    def tlc_local_path(self) -> Path:
        year, month = self.TLC_MONTH.split("-")
        return (
            DATA_DIR
            / "tlc"
            / f"year={year}"
            / f"month={month}"
            / f"{self.TLC_DATASET}_{self.TLC_MONTH}.parquet"
        )


settings = Settings()

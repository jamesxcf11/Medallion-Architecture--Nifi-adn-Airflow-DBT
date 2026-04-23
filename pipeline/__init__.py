"""Modular ETL package used by Airflow DAGs.

Layout:
    config.py         - env-driven settings (pydantic-settings)
    logging_setup.py  - structured logging helper
    extract.py        - TLC Parquet live download (chunked)
    transform.py      - schema casting, null handling, reconciliation
    load.py           - idempotent ClickHouse INSERT helpers
"""
__version__ = "0.1.0"

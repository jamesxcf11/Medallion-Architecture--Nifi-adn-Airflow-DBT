"""Structured logging configuration.

Every module in this package should call ``get_logger(__name__)`` instead of
using ``print``. Format includes timestamp, level, module, and message.
"""
from __future__ import annotations

import logging
import os
import sys

_CONFIGURED = False

_FMT = "%(asctime)s | %(levelname)-7s | %(name)s | %(message)s"
_DATEFMT = "%Y-%m-%d %H:%M:%S"


def _configure_root() -> None:
    global _CONFIGURED
    if _CONFIGURED:
        return
    level = os.getenv("LOG_LEVEL", "INFO").upper()
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter(_FMT, datefmt=_DATEFMT))
    root = logging.getLogger()
    root.setLevel(level)
    # Replace handlers to avoid duplicate logs under Airflow.
    root.handlers = [handler]
    _CONFIGURED = True


def get_logger(name: str) -> logging.Logger:
    """Return a module logger with the shared format."""
    _configure_root()
    return logging.getLogger(name)

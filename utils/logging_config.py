"""Shared structured-ish logging setup used by every component.

Using one configuration function keeps log formatting consistent across the
ingestion service, the transformation modules, and the Airflow tasks.
"""

from __future__ import annotations

import logging
import sys

_LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"


def get_logger(name: str, level: int = logging.INFO) -> logging.Logger:
    """Return a configured logger that writes to stdout exactly once.

    Idempotent: calling it repeatedly for the same name will not attach
    duplicate handlers (important inside long-running Airflow workers).
    """
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(logging.Formatter(_LOG_FORMAT))
        logger.addHandler(handler)
    logger.setLevel(level)
    logger.propagate = False
    return logger

"""Ingestion service: pull synthetic users from the Random User API and land
the raw payloads in the BRONZE layer.

Streaming is *simulated* by pulling several batches in a loop with a short sleep
between them — mirroring a micro-batch streaming pattern (e.g. Spark Structured
Streaming trigger intervals) without standing up Kafka/Event Hubs.

Run standalone:
    python -m ingestion.ingest
"""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests

from utils.config import Settings, settings
from utils.logging_config import get_logger

logger = get_logger("ingestion")


def fetch_batch(cfg: Settings) -> list[dict[str, Any]]:
    """Fetch a single batch of users from the API, with basic retries.

    Returns the list of raw user record dicts from the API's ``results`` array.
    Raises ``RuntimeError`` if all retry attempts fail.
    """
    url = f"{cfg.api_url}?results={cfg.batch_size}"
    last_error: Exception | None = None

    for attempt in range(1, cfg.max_retries + 1):
        try:
            response = requests.get(url, timeout=cfg.request_timeout)
            response.raise_for_status()
            payload = response.json()
            return validate_payload(payload)
        except (requests.RequestException, ValueError) as exc:
            last_error = exc
            wait = 2 ** (attempt - 1)  # exponential backoff: 1s, 2s, 4s...
            logger.warning(
                "Fetch attempt %d/%d failed: %s. Retrying in %ds.",
                attempt,
                cfg.max_retries,
                exc,
                wait,
            )
            time.sleep(wait)

    raise RuntimeError(f"Failed to fetch batch after {cfg.max_retries} attempts: {last_error}")


def validate_payload(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Validate the API contract and return the list of user records.

    The Random User API returns ``{"results": [...], "info": {...}}``. Anything
    else is treated as a contract violation.
    """
    if not isinstance(payload, dict) or "results" not in payload:
        raise ValueError("Malformed API payload: missing 'results' key")
    results = payload["results"]
    if not isinstance(results, list) or not results:
        raise ValueError("Malformed API payload: 'results' is empty or not a list")
    return results


def write_bronze(records: list[dict[str, Any]], batch_id: str, cfg: Settings) -> Path:
    """Write a batch of raw records to the bronze layer as line-delimited JSON.

    Each line is wrapped with ingest metadata so we retain full lineage.
    """
    cfg.ensure_dirs()
    ingest_ts = datetime.now(timezone.utc).isoformat()
    out_path = cfg.bronze_dir / f"users_{batch_id}.json"

    with out_path.open("w", encoding="utf-8") as fh:
        for record in records:
            wrapped = {
                "_ingest_ts": ingest_ts,
                "_batch_id": batch_id,
                "record": record,
            }
            fh.write(json.dumps(wrapped) + "\n")

    logger.info("Wrote %d records to %s", len(records), out_path)
    return out_path


def run_ingestion(cfg: Settings = settings) -> list[Path]:
    """Run the full simulated-streaming ingestion: N batches into bronze.

    Returns the list of bronze file paths written.
    """
    logger.info(
        "Starting ingestion: %d batches x %d records (interval=%.1fs)",
        cfg.num_batches,
        cfg.batch_size,
        cfg.batch_interval_seconds,
    )
    written: list[Path] = []

    for i in range(cfg.num_batches):
        batch_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + f"_{i:03d}"
        records = fetch_batch(cfg)
        written.append(write_bronze(records, batch_id, cfg))
        if i < cfg.num_batches - 1:
            time.sleep(cfg.batch_interval_seconds)  # simulate stream cadence

    logger.info("Ingestion complete: %d bronze files written", len(written))
    return written


if __name__ == "__main__":
    run_ingestion()

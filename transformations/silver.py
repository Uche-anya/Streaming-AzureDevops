"""Silver transformation: BRONZE (raw JSON) -> SILVER (clean, typed parquet).

Responsibilities:
  * read all bronze line-delimited JSON files
  * flatten the nested Random User record into flat columns
  * normalize types, drop nulls on key fields, and deduplicate
  * persist as a single parquet snapshot in the silver layer

Run standalone:
    python -m transformations.silver
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pandas as pd

from utils.config import Settings, settings
from utils.logging_config import get_logger

logger = get_logger("transform.silver")

SILVER_FILENAME = "users_silver.parquet"

# Columns that must be present and non-null for a record to be considered valid.
REQUIRED_FIELDS = ["user_id", "email", "country"]


def read_bronze(cfg: Settings) -> list[dict[str, Any]]:
    """Load every wrapped record from all bronze JSON files."""
    records: list[dict[str, Any]] = []
    for path in sorted(cfg.bronze_dir.glob("users_*.json")):
        with path.open("r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    records.append(json.loads(line))
    logger.info("Read %d raw records from bronze", len(records))
    return records


def flatten_record(wrapped: dict[str, Any]) -> dict[str, Any]:
    """Flatten one wrapped bronze record into the silver schema.

    Defensive access (``.get``) is used throughout so a single malformed record
    degrades to nulls instead of crashing the whole batch.
    """
    rec = wrapped.get("record", {})
    name = rec.get("name", {}) or {}
    location = rec.get("location", {}) or {}
    login = rec.get("login", {}) or {}
    dob = rec.get("dob", {}) or {}
    registered = rec.get("registered", {}) or {}

    return {
        "user_id": login.get("uuid"),
        "first_name": name.get("first"),
        "last_name": name.get("last"),
        "gender": rec.get("gender"),
        "email": rec.get("email"),
        "country": location.get("country"),
        "city": location.get("city"),
        "registered_date": registered.get("date"),
        "age": dob.get("age"),
        "ingest_ts": wrapped.get("_ingest_ts"),
    }


def clean(df: pd.DataFrame) -> pd.DataFrame:
    """Normalize types, drop invalid rows, and deduplicate."""
    if df.empty:
        return df

    # Type normalization
    df["registered_date"] = pd.to_datetime(
        df["registered_date"], errors="coerce", utc=True
    ).dt.date
    df["ingest_ts"] = pd.to_datetime(df["ingest_ts"], errors="coerce", utc=True)
    df["age"] = pd.to_numeric(df["age"], errors="coerce").astype("Int64")

    # Trim/normalize strings
    for col in ["first_name", "last_name", "gender", "email", "country", "city"]:
        df[col] = df[col].astype("string").str.strip()
    df["email"] = df["email"].str.lower()

    # Drop rows missing required fields, then dedupe by user_id
    before = len(df)
    df = df.dropna(subset=REQUIRED_FIELDS)
    df = df.drop_duplicates(subset=["user_id"], keep="last")
    logger.info("Cleaned records: %d -> %d (dropped %d)", before, len(df), before - len(df))
    return df.reset_index(drop=True)


def build_silver(cfg: Settings = settings) -> Path:
    """Run the full bronze -> silver transformation and write parquet."""
    cfg.ensure_dirs()
    raw = read_bronze(cfg)
    flattened = [flatten_record(r) for r in raw]
    df = pd.DataFrame(flattened)
    df = clean(df)

    out_path = cfg.silver_dir / SILVER_FILENAME
    df.to_parquet(out_path, index=False)
    logger.info("Wrote %d clean records to %s", len(df), out_path)
    return out_path


if __name__ == "__main__":
    build_silver()

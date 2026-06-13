"""Gold aggregation: SILVER (clean users) -> GOLD (analytics tables).

Produces three analytics-ready tables:
  * users_by_country     - user_count per country
  * users_by_gender      - user_count per gender
  * daily_registrations  - user_count per registration date

Run standalone:
    python -m transformations.gold
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from utils.config import Settings, settings
from utils.logging_config import get_logger
from transformations.silver import SILVER_FILENAME

logger = get_logger("transform.gold")


def _load_silver(cfg: Settings) -> pd.DataFrame:
    path = cfg.silver_dir / SILVER_FILENAME
    if not path.exists():
        raise FileNotFoundError(
            f"Silver dataset not found at {path}. Run the silver step first."
        )
    return pd.read_parquet(path)


def users_by_country(df: pd.DataFrame) -> pd.DataFrame:
    """Count of users grouped by country, descending."""
    return (
        df.groupby("country", dropna=True)
        .size()
        .reset_index(name="user_count")
        .sort_values("user_count", ascending=False)
        .reset_index(drop=True)
    )


def users_by_gender(df: pd.DataFrame) -> pd.DataFrame:
    """Count of users grouped by gender."""
    return (
        df.groupby("gender", dropna=True)
        .size()
        .reset_index(name="user_count")
        .sort_values("user_count", ascending=False)
        .reset_index(drop=True)
    )


def daily_registrations(df: pd.DataFrame) -> pd.DataFrame:
    """Count of users grouped by registration date (a simple trend table)."""
    return (
        df.groupby("registered_date", dropna=True)
        .size()
        .reset_index(name="user_count")
        .sort_values("registered_date")
        .reset_index(drop=True)
    )


def build_gold(cfg: Settings = settings) -> dict[str, Path]:
    """Run all gold aggregations and persist each as parquet."""
    cfg.ensure_dirs()
    df = _load_silver(cfg)
    logger.info("Loaded %d silver records for aggregation", len(df))

    tables = {
        "users_by_country": users_by_country(df),
        "users_by_gender": users_by_gender(df),
        "daily_registrations": daily_registrations(df),
    }

    outputs: dict[str, Path] = {}
    for name, table in tables.items():
        out_path = cfg.gold_dir / f"{name}.parquet"
        table.to_parquet(out_path, index=False)
        outputs[name] = out_path
        logger.info("Wrote gold table '%s' (%d rows) to %s", name, len(table), out_path)

    return outputs


if __name__ == "__main__":
    build_gold()

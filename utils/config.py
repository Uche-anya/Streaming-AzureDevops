"""Central, environment-driven configuration for the streaming pipeline.

Every path in the project resolves through this module. That single point of
indirection is what lets us swap the local filesystem ("mock data lake") for
real Azure Data Lake Storage Gen2 without touching any business logic.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

# Project root = two levels up from this file (utils/config.py -> project root)
PROJECT_ROOT = Path(__file__).resolve().parents[1]

# Allow overriding the storage root via env var so the same code works in a
# container (e.g. /opt/airflow/storage) and on a developer laptop.
STORAGE_ROOT = Path(os.getenv("PIPELINE_STORAGE_ROOT", PROJECT_ROOT / "storage"))


@dataclass(frozen=True)
class Settings:
    """Runtime settings, overridable through environment variables."""

    api_url: str = os.getenv("RANDOMUSER_API_URL", "https://randomuser.me/api/")
    # How many users to pull per API call (the API supports `?results=`).
    batch_size: int = int(os.getenv("INGEST_BATCH_SIZE", "25"))
    # How many batches to pull per ingestion run (simulated streaming window).
    num_batches: int = int(os.getenv("INGEST_NUM_BATCHES", "4"))
    # Seconds to sleep between batches to simulate a stream.
    batch_interval_seconds: float = float(os.getenv("INGEST_INTERVAL_SECONDS", "1.0"))
    # HTTP timeout / retry behaviour.
    request_timeout: int = int(os.getenv("INGEST_REQUEST_TIMEOUT", "15"))
    max_retries: int = int(os.getenv("INGEST_MAX_RETRIES", "3"))

    bronze_dir: Path = STORAGE_ROOT / "bronze"
    silver_dir: Path = STORAGE_ROOT / "silver"
    gold_dir: Path = STORAGE_ROOT / "gold"

    def ensure_dirs(self) -> None:
        """Create the layer directories if they do not yet exist."""
        for path in (self.bronze_dir, self.silver_dir, self.gold_dir):
            path.mkdir(parents=True, exist_ok=True)


# A module-level singleton is convenient and safe because Settings is frozen.
settings = Settings()

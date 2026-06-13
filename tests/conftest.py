"""Shared pytest fixtures: a sample API payload and an isolated Settings that
points the data-lake layers at a temporary directory.
"""

from __future__ import annotations

import pytest

from utils.config import Settings


@pytest.fixture
def sample_api_payload() -> dict:
    """A minimal but realistic Random User API response (2 users)."""
    return {
        "results": [
            {
                "gender": "female",
                "name": {"first": "Ada", "last": "Lovelace"},
                "location": {"country": "United Kingdom", "city": "London"},
                "email": "ADA@example.com",
                "login": {"uuid": "uuid-1"},
                "dob": {"age": 36},
                "registered": {"date": "2021-05-01T10:00:00.000Z"},
            },
            {
                "gender": "male",
                "name": {"first": "Alan", "last": "Turing"},
                "location": {"country": "United Kingdom", "city": "Maida Vale"},
                "email": "alan@example.com",
                "login": {"uuid": "uuid-2"},
                "dob": {"age": 41},
                "registered": {"date": "2022-06-15T08:30:00.000Z"},
            },
        ],
        "info": {"results": 2, "version": "1.4"},
    }


@pytest.fixture
def tmp_settings(tmp_path) -> Settings:
    """Settings whose bronze/silver/gold dirs live under a pytest tmp dir."""
    cfg = Settings(
        num_batches=1,
        batch_size=2,
        batch_interval_seconds=0.0,
        bronze_dir=tmp_path / "bronze",
        silver_dir=tmp_path / "silver",
        gold_dir=tmp_path / "gold",
    )
    cfg.ensure_dirs()
    return cfg

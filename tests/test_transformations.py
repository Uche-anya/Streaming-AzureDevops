"""Tests for the silver cleaning and gold aggregation logic."""

from __future__ import annotations

import pandas as pd

from ingestion import ingest
from transformations import silver, gold


def _seed_bronze(cfg, payload):
    """Write the sample payload into the bronze layer for the given settings."""
    ingest.write_bronze(payload["results"], "seed", cfg)


def test_silver_flatten_and_clean(tmp_settings, sample_api_payload):
    _seed_bronze(tmp_settings, sample_api_payload)
    out_path = silver.build_silver(tmp_settings)

    # Output existence check
    assert out_path.exists()

    df = pd.read_parquet(out_path)
    # Expected normalized schema
    expected_cols = {
        "user_id", "first_name", "last_name", "gender", "email",
        "country", "city", "registered_date", "age", "ingest_ts",
    }
    assert expected_cols.issubset(set(df.columns))

    # Two valid users, emails lowercased, ages typed as integers
    assert len(df) == 2
    assert set(df["email"]) == {"ada@example.com", "alan@example.com"}
    assert df["age"].tolist() == [36, 41]


def test_silver_drops_records_missing_required_fields(tmp_settings, sample_api_payload):
    # Corrupt one record: remove the email (a required field)
    sample_api_payload["results"][0]["email"] = None
    _seed_bronze(tmp_settings, sample_api_payload)

    df = pd.read_parquet(silver.build_silver(tmp_settings))
    assert len(df) == 1
    assert df.iloc[0]["email"] == "alan@example.com"


def test_gold_aggregations_are_correct(tmp_settings, sample_api_payload):
    _seed_bronze(tmp_settings, sample_api_payload)
    silver.build_silver(tmp_settings)
    outputs = gold.build_gold(tmp_settings)

    # All three gold tables produced
    assert set(outputs) == {"users_by_country", "users_by_gender", "daily_registrations"}

    by_country = pd.read_parquet(outputs["users_by_country"])
    # Both sample users are in the United Kingdom
    assert by_country.loc[by_country["country"] == "United Kingdom", "user_count"].iloc[0] == 2

    by_gender = pd.read_parquet(outputs["users_by_gender"])
    assert set(by_gender["gender"]) == {"female", "male"}
    assert by_gender["user_count"].sum() == 2

    daily = pd.read_parquet(outputs["daily_registrations"])
    # Two distinct registration dates -> two rows, one user each
    assert len(daily) == 2
    assert daily["user_count"].tolist() == [1, 1]

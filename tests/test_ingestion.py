"""Tests for the ingestion service: API contract validation + bronze output."""

from __future__ import annotations

import json

import pytest

from ingestion import ingest


def test_validate_payload_accepts_valid(sample_api_payload):
    results = ingest.validate_payload(sample_api_payload)
    assert isinstance(results, list)
    assert len(results) == 2
    assert results[0]["login"]["uuid"] == "uuid-1"


@pytest.mark.parametrize(
    "bad_payload",
    [
        {},                          # missing 'results'
        {"results": []},             # empty list
        {"results": "not-a-list"},   # wrong type
    ],
)
def test_validate_payload_rejects_malformed(bad_payload):
    with pytest.raises(ValueError):
        ingest.validate_payload(bad_payload)


def test_write_bronze_creates_file(tmp_settings, sample_api_payload):
    records = sample_api_payload["results"]
    out_path = ingest.write_bronze(records, "testbatch", tmp_settings)

    # Output existence check
    assert out_path.exists()

    # Each line is a wrapped record with lineage metadata
    lines = out_path.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 2
    first = json.loads(lines[0])
    assert first["_batch_id"] == "testbatch"
    assert "_ingest_ts" in first
    assert first["record"]["login"]["uuid"] == "uuid-1"


def test_fetch_batch_uses_validation(monkeypatch, tmp_settings, sample_api_payload):
    """fetch_batch should return validated results without hitting the network."""

    class _FakeResponse:
        def raise_for_status(self):
            return None

        def json(self):
            return sample_api_payload

    monkeypatch.setattr(ingest.requests, "get", lambda *a, **k: _FakeResponse())

    results = ingest.fetch_batch(tmp_settings)
    assert len(results) == 2

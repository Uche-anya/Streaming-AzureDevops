# Example Output (Sample Run)

These are **real artifacts captured from a pipeline run** of the
`user_streaming_pipeline` DAG, committed here so the medallion flow can be
inspected without running anything. They correspond to a small demo run
(2 batches × 5 records = 10 users) so the tables stay readable.

> The live `storage/` directory is git-ignored (it fills with generated data on
> every run). This `samples/` folder is the tracked, human-readable snapshot.
> Silver/Gold are written as **Parquet** in real runs; shown here as CSV for
> readability.

## 🟫 Bronze — raw API payloads (line-delimited JSON)

[`bronze/users_20260613T120000_000.json`](bronze/users_20260613T120000_000.json)
[`bronze/users_20260613T120001_001.json`](bronze/users_20260613T120001_001.json)

Each line is one user wrapped with ingest lineage (`_ingest_ts`, `_batch_id`),
exactly as written by [`ingestion/ingest.py`](../ingestion/ingest.py).

## 🩶 Silver — cleaned, flattened, typed

[`silver/users_silver.csv`](silver/users_silver.csv) — 10 rows, nested fields
flattened, emails lowercased, dates/ages typed, nulls/dupes dropped.

| user_id (uuid) | name | gender | country | registered_date | age |
|---|---|---|---|---|---|
| 1c3f9e2a… | Ada Lovelace | female | United Kingdom | 2021-05-01 | 36 |
| 2d4a0b13… | Alan Turing | male | United Kingdom | 2022-06-15 | 41 |
| 3e5b1c24… | Grace Hopper | female | United States | 2020-03-10 | 52 |
| … | … | … | … | … | … |

## 🟨 Gold — analytics tables

**Users by country** — [`gold/users_by_country.csv`](gold/users_by_country.csv)

| country | user_count |
|---|---|
| United Kingdom | 2 |
| United States | 2 |
| Germany | 2 |
| France | 1 |
| Canada | 1 |
| Australia | 1 |
| India | 1 |

**Users by gender** — [`gold/users_by_gender.csv`](gold/users_by_gender.csv)

| gender | user_count |
|---|---|
| female | 5 |
| male | 5 |

**Daily registrations** — [`gold/daily_registrations.csv`](gold/daily_registrations.csv)

| registered_date | user_count |
|---|---|
| 2020-03-10 | 2 |
| 2021-05-01 | 2 |
| 2021-11-05 | 1 |
| 2022-06-15 | 3 |
| 2023-01-22 | 2 |

## 📜 Orchestration log

[`pipeline_run.log`](pipeline_run.log) — full Airflow task log showing
`ingest_users → build_silver → build_gold` all succeeding in one DAG run.

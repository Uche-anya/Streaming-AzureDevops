# Real-Time User Data Streaming and Analytics Pipeline

A portfolio-grade data engineering project that simulates a **real-time streaming
ingestion and analytics platform** built on a modern **medallion architecture**
(Bronze → Silver → Gold), orchestrated with **Apache Airflow on Astronomer (Astro Runtime)**, containerized
with **Docker**, and delivered through **Azure DevOps CI/CD pipelines**.

> ⚠️ This project is built for **demonstration and learning**. It runs entirely
> locally and mocks the cloud storage layer, so no Azure subscription is required.
> Every component, however, mirrors patterns used in production data platforms.

---

## 📌 Project Overview

The pipeline continuously ingests synthetic user profiles from the public
[Random User API](https://randomuser.me/api/), lands the raw payloads in a
**Bronze** layer, cleans and structures them in a **Silver** layer, and produces
analytics-ready aggregate tables in a **Gold** layer. Airflow schedules and
orchestrates the end-to-end flow, while Azure DevOps automates linting, testing,
and image builds.

**What it demonstrates:**

- Streaming/batch ingestion from a live REST API
- The medallion (Bronze/Silver/Gold) lakehouse pattern
- Orchestration with dependency-aware Airflow DAGs (retries + logging)
- Containerization and local environment reproducibility with Docker Compose
- CI/CD automation (lint, test, build) with Azure DevOps YAML pipelines
- Clean, testable, configuration-driven Python

---

## 🏗️ Architecture

```
                       ┌──────────────────────────┐
                       │     Random User API       │
                       │   https://randomuser.me   │
                       └────────────┬──────────────┘
                                    │  HTTPS (batched "stream")
                                    ▼
                  ┌──────────────────────────────────┐
                  │   Ingestion Service (Python)      │
                  │   ingestion/ingest.py             │
                  └────────────────┬──────────────────┘
                                   │ raw JSON
                                   ▼
        ╔═══════════════════════ DATA LAKE (medallion) ═══════════════════════╗
        ║                                                                      ║
        ║   ┌──────────┐      ┌──────────┐      ┌──────────────────────────┐  ║
        ║   │  BRONZE  │ ───▶ │  SILVER  │ ───▶ │           GOLD           │  ║
        ║   │ raw JSON │      │ cleaned  │      │  aggregated analytics    │  ║
        ║   │  files   │      │ parquet/ │      │  - users by country      │  ║
        ║   │          │      │   csv    │      │  - users by gender       │  ║
        ║   │          │      │          │      │  - daily registrations   │  ║
        ║   └──────────┘      └──────────┘      └──────────────────────────┘  ║
        ║   (mocks Azure Data Lake Storage Gen2 containers)                    ║
        ╚══════════════════════════════════════════════════════════════════════╝
                                   ▲
                                   │ schedules + dependency graph
                  ┌────────────────┴──────────────────┐
                  │     Apache Airflow (DAG)           │
                  │  ingest → transform → aggregate    │
                  └────────────────────────────────────┘

   ─────────────────────────────────────────────────────────────────────────────
   CI/CD:  Azure DevOps Pipelines  →  lint (flake8/black) → pytest → docker build
                                   →  simulated deploy (CD)
```

A more detailed text diagram lives in [ARCHITECTURE.md](ARCHITECTURE.md).

---

## 🧰 Tech Stack

| Concern            | Technology                                   |
|--------------------|----------------------------------------------|
| Language           | Python 3.11                                  |
| Ingestion          | `requests`, Random User API                  |
| Transformation     | `pandas` (+ optional **PySpark** structure)  |
| Storage format     | JSON (bronze), Parquet/CSV (silver/gold)     |
| Orchestration      | Apache Airflow on **Astronomer (Astro Runtime)** |
| Containerization   | Docker + Astro CLI + Docker Compose          |
| CI/CD              | Azure DevOps Pipelines (YAML)                |
| IaC (placeholder)  | Terraform skeleton for Azure                 |
| Testing            | pytest, flake8, black                        |

---

## 📦 Repository Structure

```
azure-streaming-pipeline/
│
├── Dockerfile                 # Astro Runtime image (Airflow) — built by Astro CLI
├── packages.txt               # OS-level deps for the Astro image
├── airflow_settings.yaml      # local Airflow pools/vars loaded by `astro dev start`
├── .astro/                    # Astro CLI project config
│
├── dags/                      # Airflow DAGs (orchestration)
│   └── streaming_pipeline_dag.py
├── ingestion/                 # API ingestion → bronze
│   └── ingest.py
├── transformations/           # bronze → silver → gold logic
│   ├── silver.py
│   ├── gold.py
│   └── spark_silver.py        # optional PySpark structure (not executed)
├── storage/                   # local mock of the data lake
│   ├── bronze/                # raw JSON
│   ├── silver/                # cleaned parquet/csv
│   └── gold/                  # aggregated analytics
├── utils/                     # shared helpers (config, logging)
│   ├── config.py
│   └── logging_config.py
├── docker/                    # standalone ingestion Dockerfile
│   └── Dockerfile.ingestion
├── pipelines/azure/           # Azure DevOps YAML pipelines
│   ├── ci-pipeline.yml        # lint → test → build (incl. Astro image)
│   └── cd-pipeline.yml        # astro deploy (staging → prod)
├── infra/                     # Terraform / IaC placeholders (ADLS Gen2)
│   └── main.tf
├── tests/                     # unit tests
│   ├── test_ingestion.py
│   └── test_transformations.py
├── requirements.txt           # runtime deps layered onto the Astro image
├── requirements-dev.txt       # lint/test tooling for CI
├── docker-compose.yml         # standalone ingestion service only
├── ARCHITECTURE.md
└── README.md
```

---

## 🔄 How Airflow Orchestrates the Pipeline

The DAG [`streaming_pipeline_dag.py`](dags/streaming_pipeline_dag.py) defines a
linear, dependency-aware flow that runs on a schedule (default: every 10 minutes):

```
ingest_users  ──▶  build_silver  ──▶  build_gold
```

- **`ingest_users`** — calls the Random User API in batches (simulated streaming)
  and writes raw JSON to the bronze layer.
- **`build_silver`** — reads the newest bronze files, cleans/normalizes the
  records (drops nulls, flattens nested fields) and writes Parquet to silver.
- **`build_gold`** — aggregates silver into analytics tables and writes them to
  gold.

Each task has **retries with exponential backoff** and emits structured logs.
Tasks are wired with the `>>` dependency operator so a downstream task only runs
after its upstream succeeds.

---

## 🚀 How Azure DevOps Is Used

Two YAML pipelines live in [`pipelines/azure/`](pipelines/azure/):

**CI — [`ci-pipeline.yml`](pipelines/azure/ci-pipeline.yml)** (runs on every commit/PR):
1. Install dependencies
2. **Lint** with `black --check` and `flake8`
3. **Unit test** with `pytest`
4. **Build** the container images (Astro/Airflow image + ingestion image) and run
   `astro dev parse` to validate DAG integrity

**CD — [`cd-pipeline.yml`](pipelines/azure/cd-pipeline.yml)** (`astro deploy`):
- Installs the Astro CLI and runs `astro deploy <DEPLOYMENT_ID>` to ship the
  image + DAGs to an Astronomer Deployment (staging → production with a manual
  approval gate). If you don't have an Astronomer org yet, the steps run in a
  documented **simulated** mode (the real `astro deploy` command is included,
  ready to uncomment once the `ASTRO_API_TOKEN` / `ASTRO_DEPLOYMENT_ID` pipeline
  secrets are set).

---

## ▶️ Running Locally with Astronomer (Astro CLI)

Airflow runs through the **Astro Runtime**, managed by the **Astro CLI** — the
same workflow Astronomer customers use in production.

**Prerequisites:** Docker Desktop + the [Astro CLI](https://docs.astronomer.io/astro/cli/install-cli).

```bash
# 1. Start the full Airflow stack (webserver, scheduler, triggerer, metadata DB)
#    from ./Dockerfile. Astro wires it all up for you.
astro dev start

# 2. Open the Airflow UI
#    http://localhost:8080   (user: admin / pass: admin)

# 3. Enable & trigger the "user_streaming_pipeline" DAG from the UI,
#    or let the schedule fire it automatically.

# 4. Inspect the output layers
ls storage/bronze   # raw JSON batches
ls storage/silver   # cleaned parquet
ls storage/gold     # aggregated analytics

# 5. Stop the stack when done
astro dev stop
```

> Deploy to the cloud with `astro deploy <DEPLOYMENT_ID>` (automated in the CD
> pipeline). The same `./Dockerfile` runs locally and on Astronomer.

### Running without Docker (quick local demo)

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# Run the full flow end-to-end once
python -m ingestion.ingest        # API  -> bronze
python -m transformations.silver  # bronze -> silver
python -m transformations.gold    # silver -> gold

# Run the tests
pytest -q
```

---

## 📊 Example Output

Don't want to run it? Browse a captured run in **[`samples/`](samples/)** — real
Bronze/Silver/Gold artifacts plus the full Airflow task log
([`samples/pipeline_run.log`](samples/pipeline_run.log)) showing
`ingest_users → build_silver → build_gold` succeeding end-to-end.

| Layer  | Example artifact |
|--------|------------------|
| Bronze | [raw JSON batches](samples/bronze/) |
| Silver | [cleaned, typed users (CSV preview)](samples/silver/users_silver.csv) |
| Gold   | [users by country](samples/gold/users_by_country.csv) · [by gender](samples/gold/users_by_gender.csv) · [daily registrations](samples/gold/daily_registrations.csv) |

See **[samples/README.md](samples/README.md)** for the rendered tables.

## 🧪 Testing

The [`tests/`](tests/) suite covers the three highest-value checks:

- **API response validation** — the ingestion parser handles the API contract and
  rejects malformed payloads.
- **Transformation correctness** — cleaning produces the expected normalized
  schema and the gold aggregations compute correct counts.
- **Output existence** — files land in the expected layer directories.

```bash
pytest -q
```

---

## 💡 Why This Project Demonstrates Real Data Engineering Skills

- **Medallion architecture** — the same Bronze/Silver/Gold pattern used in
  production lakehouses on Azure, Databricks, and Snowflake.
- **Orchestration mindset** — idempotent, retry-aware, dependency-ordered tasks
  rather than ad-hoc scripts.
- **Separation of concerns** — ingestion, transformation, orchestration, config,
  and infra are cleanly decoupled and independently testable.
- **DevOps maturity** — automated lint/test/build gates and a deploy stage prove
  comfort with CI/CD, not just notebooks.
- **Reproducibility** — one `docker compose up` recreates the whole environment.
- **Cloud-ready** — the storage abstraction and Terraform skeleton show a clear
  path to real Azure Data Lake Storage Gen2 with minimal code change.

---

## 🔌 Path to Real Azure Deployment

The local `storage/` directory mocks ADLS Gen2 containers. To go live you would:

1. Provision the resources in [`infra/main.tf`](infra/main.tf) (Storage Account +
   containers, optionally Azure Container Instances / AKS for Airflow).
2. Swap the local filesystem writes in `utils/config.py` for the
   `azure-storage-file-datalake` SDK (or `abfss://` paths via fsspec/adlfs).
3. Wire the CD pipeline's commented `az` commands to your service connection.

No business logic changes are required — only the storage backend.

# FinSight

**Financial data engineering, settlement reconciliation and explainable reporting on synthetic INR payments.**

FinSight follows a payment from a raw CSV through validation, warehouse loading, reconciliation and a reviewable financial report. The demo includes a one-paise mismatch, duplicate postings and missing settlements. It keeps invalid inputs, accounting exceptions and behavioral signals separate so an analyst can see why a record needs attention.

[Architecture](ARCHITECTURE.md) · [Operating guide](RUNBOOK.md) · [Technical report](docs/TECHNICAL_REPORT.md) · [Five-minute demo](docs/DEMO.md)

![FinSight operations dashboard showing the seven-day payment trend](docs/screenshots/overview.png)

## Start locally

From the repository root, use Python 3.13 with venv support. The first launch downloads pinned dependencies into a dedicated .venv-web environment. The default demo uses Pandas, SQLite and offline explanations. It needs no database service, Java, cloud account or API key.

**Windows PowerShell**

```powershell
python scripts/demo.py
```

**Linux or Ubuntu WSL with Python 3.13**

```bash
python3.13 scripts/demo.py
```

Open [the dashboard](http://127.0.0.1:8501) and enter a temporary role token from the private terminal. Choose **18 Dec 2026** for the held-out score queue. Seven business dates each contain 10,000 transactions. Explore the [OpenAPI documentation](http://127.0.0.1:8765/docs) with the same token. Stop both servers with Ctrl+C. See [deployment and isolated checks](docs/DEPLOYMENT.md) for PostgreSQL, Docker, cloud verification and test commands.

## How it works

```mermaid
flowchart LR
    CSV[Synthetic CSV] --> Engine[Pandas or local PySpark]
    Engine --> Reject[Quarantine]
    Engine --> Batch[Date-partitioned Parquet]
    Batch --> Gate[Quality gates]
    Gate --> Local[SQLite or PostgreSQL]
    Gate -. optional .-> BQ[BigQuery]
    Local --> Controls[Reconciliation and report controls]
    Batch --> Scores[Rules and Isolation Forest]
    Controls --> API[Read-only FastAPI]
    Scores --> API
    Local --> API
    BQ -. optional .-> API
    API --> UI[Streamlit and Plotly]
    DAG[Airflow daily workflow] -. orchestrates .-> Engine
```

- **Engineering** — Python, Pandas, PyArrow and PySpark. Deterministic batches, date partitions, first-valid deduplication and integer paise.
- **Warehouse** — SQLite for local exploration, PostgreSQL for transactional loads and SQL analytics, optional BigQuery Sandbox for direct Parquet loads.
- **Operations** — Airflow data intervals, retries and quality gates. Nine Streamlit pages consume FastAPI with Pydantic validation and role checks.
- **Analysis** — Historical features, scikit-learn Isolation Forest, statistical rules and YAML report controls. Downloads include source lineage, explanation evidence and pending human review.

| Reconciliation | Anomaly detection | Financial reports |
|---|---|---|
| [![One-paise variances](docs/screenshots/reconciliation.png)](docs/screenshots/reconciliation.png) | [![Held-out model comparison](docs/screenshots/anomalies.png)](docs/screenshots/anomalies.png) | [![Controlled report](docs/screenshots/reports.png)](docs/screenshots/reports.png) |

## Measured results

The first two columns compare [WSL2 local ETL](benchmarks/pandas-vs-spark.json) on the same input. [PostgreSQL 17.12](benchmarks/postgres-17.json) used a separate Windows run. Each size has an equal number of settlement records. Timings are observations on one machine.

| Transactions | Pandas (s) | Spark local[2] (s) | PostgreSQL load (s) | Replay (ms) | Exceptions |
|---:|---:|---:|---:|---:|---:|
| 10,000 | 0.2147 | 20.0839 | 1.1462 | 70.2 | 50 |
| 100,000 | 0.9812 | 20.9880 | 15.8605 | 50.5 | 500 |
| 1,000,000 | 8.4599 | 35.8686 | 169.8641 | 111.8 | 5,000 |

Pandas was faster across these local runs. Spark startup alone took 5.2637 s at one million rows. In a [separate PostgreSQL experiment](benchmarks/reconciliation-17.json), fetching 500 exceptions took a median 147.098 ms through the view and 1.961 ms from a temporary snapshot. Building it took 128.170 ms. The [technical report](docs/TECHNICAL_REPORT.md) explains why the live view remains in use.

### Held-out behavioral signals

[Two chronological experiments](benchmarks/anomaly-detection.json) used 80,000 training, 20,000 validation and 20,000 test rows per seed. The statistical baseline achieved higher F1 on both seeds. These labels describe injected synthetic behavior only.

| Seed | Method | Precision | Recall | F1 | PR-AUC |
|---:|---|---:|---:|---:|---:|
| 42 | Rules | 0.5831 | 0.6262 | 0.6039 | 0.5836 |
| 42 | Isolation Forest | 0.6018 | 0.4857 | 0.5375 | 0.5396 |
| 73 | Rules | 0.5687 | 0.6405 | 0.6025 | 0.5632 |
| 73 | Isolation Forest | 0.4865 | 0.5143 | 0.5000 | 0.4940 |

## Verification boundaries

| Component | Evidence |
|---|---|
| Windows | 41 core and 11 web tests passed, eight optional skips, zero failures. [Edge and HTTP checks](benchmarks/application-verification.md) covered all nine pages, downloads, filters and access denials. |
| WSL2 | Two Spark parity tests using Java 21, nine Airflow tests and twelve reporting tests passed in isolated Python 3.12 environments. |
| PostgreSQL | Nine ETL and warehouse tests passed on a disposable PostgreSQL 17.12 server including three live integration tests. The web store queried real tables. Counts overlap with the core suite. |
| Airflow | [Five initial](benchmarks/airflow-verification.json) and [six expanded](benchmarks/airflow-reporting.json) DAG test executions include deliberate failure and recovery. The operator also manually triggered eight original tasks via standalone UI in 8.99 seconds. Automatic daily scheduling and Astro Runtime remain unverified. |
| Google Cloud | [Operator-verified Sandbox](benchmarks/bigquery-sandbox.json) loaded 10,000 transactions and 10,000 settlements, skipped replay and passed seven checks including 50 exceptions. GCS, the BigQuery web adapter and Gemini have only mock coverage. |
| Docker Compose | [Local WSL smoke test](scripts/compose_smoke.sh) built the images and verified PostgreSQL, seven seeded days, report controls, API authorization and Streamlit health. Browser interaction tests used the SQLite deployment. |
| Automation | [Core checks](.github/workflows/checks.yml) and [isolated engines](.github/workflows/engines.yml) require no user credentials. Hosted Actions execution is pending. |

## Repository map

| Directory | Responsibility |
|---|---|
| `finsight/` | Generators, ETL engines, warehouses, anomaly experiments and financial controls |
| `finsight/web/`, `dashboard/` | REST API, access policy, local launcher and operations UI |
| `sql/`, `config/` | Warehouse migrations, analytical queries and reporting rules |
| `dags/`, `astro/` | Airflow orchestration and optional Astro configuration |
| `tests/`, `scripts/` | Regression tests, environment bootstrap and smoke checks |
| `benchmarks/`, `examples/`, `docs/` | Measured evidence, [sample report](examples/financial-report/report.json), screenshots and guides |

## Limits

Use synthetic data on loopback only. Viewer, analyst and administrator roles share temporary credentials within each role. Account aliases rotate on restart. The demo lacks production identity management, TLS and tamper-resistant audit retention. Reports are educational simulations with no RBI CIMS certification. Model scores do not establish real fraud accuracy. Cloud work is opt-in.

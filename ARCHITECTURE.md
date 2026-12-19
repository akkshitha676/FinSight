# FinSight daily processing

The Airflow 3 DAG in dags/finsight_daily.py orchestrates one complete UTC day at a time. The task functions in finsight/workflow.py also run without Airflow. No schema migrations, network calls or dataset generation occur during DAG discovery.

```text
UTC interval [start, end) + validated run parameters
    |
    generate -> validate_schema -> process -> quality_gate
                                                   |
    report <- reconcile <- load_warehouse <---------+
       |
       +--> anomaly_detection --> educational_report --> audit
```

| Task | Contract and recovery |
|---|---|
| generate | Generate five deterministic CSVs and a source digest in a private workspace. Rename the completed directory into raw/YYYY-MM-DD. A replay verifies the count and digest. |
| validate_schema | Check headers, CSV structure, nonempty inputs and the source fingerprint. |
| process | Pandas in the Airflow environment or a separate local Spark subprocess. Both share the immutable date snapshot, staging, quarantine and curated contracts. |
| quality_gate | Check each dataset's rejected fraction, minimum settlement volume relative to requested transactions, accepted transaction count and Parquet row counts in all layers. Settlement volume is a coverage heuristic. Reconciliation separately detects mismatches and orphans. |
| load_warehouse | Repeat the gate before writing, even on a task clear. Default to a daily SQLite file with unique source IDs. Close and atomically publish the complete file using an exclusive hard link. Matching daily batch IDs return SKIPPED. The optional PostgreSQL and BigQuery adapters use their existing transaction or partition mechanisms. |
| reconcile | Require the matching warehouse batch. Group postings before the full join. SQLite indexes the temporary posting aggregate. Verify that all transactions are classified. Persist signed and absolute variance by outcome. |
| report | Atomically replace the target/day summary from matching reconciliation output, including rejected counts and financial exceptions. |
| anomaly_detection | Optional offline evaluation on labeled synthetic activity. Defaults to a disabled event. Reads the current curated day, generates synthetic history and writes held-out scores for review. |
| educational_report | Optional local controlled JSON/CSV publication with independent totals checks and an offline explanation. Defaults to a disabled event. |
| audit | Record the completed report's exception count and batch ID. Each earlier task also emits an independent per-attempt event, including on failure. |

## Boundaries

- A cron data interval starts at 00:00 UTC and ends at the next midnight. The start date selects input and output paths. Automatic catchup is disabled. Explicit backfills use the same interval logic.
- The DAG is linear with all-success dependencies and a maximum of one active scheduled run. Avoid concurrent manual tests on the same storage root. The verification harness uses its own metadata DB and data root per invocation.
- Retry transient failures twice with exponential backoff from one minute, capped at five minutes. Task timeouts are 30 minutes and the full DAG timeout is two hours. The Spark subprocess has a 25-minute timeout. Deterministic policy failures use AirflowFailException to avoid repeated invalid loads. Failure callbacks log task, run and attempt IDs. There is no external alert delivery.
- XCom payloads are disabled. Tasks exchange durable files. Local workers need the same filesystem and an SQLite build supporting FULL OUTER JOIN (3.39+). This local design assumes trusted, immutable inputs and is unsuitable for unshared worker disks. The Airflow metadata DB and daily financial warehouse files are separate.
- Results live under FINSIGHT_WORKDIR/results/<target>/<day> and audits under audit/<day>/<hashed-run-id>. Only sanitized synthetic evidence belongs in Git. Airflow credentials, metadata, raw logs and financial data stay outside the checkout by default.
- FINSIGHT_WAREHOUSE is a deployment setting. Only local mode has been exercised through Airflow. External adapters need pre-existing schemas, separate authorization and externally supplied credentials. Never submit a DSN, password or token in DAG parameters. No task provisions infrastructure.
- Astro development uses the same DAG with its whitelisted Python modules and SQL copied into the mounted include directory. The supplied image targets local Pandas processing. A container cannot use the host WSL Spark interpreter without separate packaging.

## Model and report integrity

The operator reported a successful manual web trigger on standalone Airflow (eight original tasks, 8.99 seconds). The later ten-task graph was verified via DAG tests. Neither observation proves automatic scheduling. The Astro project is prepared but has not been run.

The original generator remains the default. Behavioral mode changes valid events and their corresponding settlements, then writes a separate truth file. A SHA-256 digest binds that sidecar to source metadata. The five original file digests still determine the warehouse batch ID. Malformed rows, reconciliation discrepancies and behavioral review scores remain separate.

Synthetic event times derive from the planned daily count and generator ordinal. The SQL windows read earlier rows only. Pandas computes amount deviations, pair frequency and daily opening profiles. The feature allowlist excludes identifiers, status, labels, settlement data, quarantine reasons and outcomes. Fit uses the earliest eight days without labels. Threshold selection uses two subsequent days. Later rows can see previous events in the test window, never future values or outcomes. The Airflow task reconstructs ten synthetic history days for a single held-out day. Its inputs are not live account histories.

The report publisher opens the daily SQLite warehouse read-only and validates the source hash, accepted/rejected row counts, integer amounts, approved totals, reconciliation groups, exception count and net variance identity. Optional scores must match the batch, file hash and complete transaction key set. Controls fail before explanation or publication. JSON and CSV are written together in a versioned directory via rename.

The explanation provider receives only four immutable aggregate values. It can order evidence keys. The renderer rejects any other response and builds statements from verified integers, each with a totals field reference. The provider has no database handle, transaction actions, compliance decisions or review-state controls. Human review is always pending. The CLI requires explicit Gemini selection and separate credentials. Airflow uses offline mode only.

## Read-only API and dashboard

```mermaid
flowchart LR
    Demo[Demo bootstrap] --> ETL[Pandas daily workflow]
    ETL --> DB[(SQLite daily snapshots)]
    ETL --> Files[Reports, manifests and scores]
    Browser --> UI[Streamlit and Plotly]
    UI -->|Bearer token over loopback| API[FastAPI role checks]
    API --> Store[Bounded read adapter]
    Store --> DB
    Store -. optional .-> PG[(PostgreSQL)]
    Store -. optional .-> BQ[(BigQuery)]
    API --> Evidence[Evidence validation]
    Evidence --> Files
    Evidence --> Bench[Recorded benchmarks]
    Evidence --> Store
    API --> Audit[Local request audit]
```

The demo prepares data before serving. The UI receives only a loopback API URL from the launcher and keeps the supplied token in session state. The API hashes configured tokens, enforces cumulative permissions per request and returns process-keyed HMAC aliases for accounts. It logs UTC time, request ID, role, route template, method and status. It omits authorization headers, parameters and financial rows. Only administrators can read recent events through the API. The audit log is local and needs operator-managed retention.

The input date selects a daily read-only SQLite snapshot. Rolling totals attach at most six neighboring snapshots. PostgreSQL uses read-only transactions and statement timeouts. BigQuery uses validated identifiers, partition filters, published batch joins, dry runs and per-query billing caps. All three paths bind filter values. Reports must match a publication digest, batch, date, control status, warehouse summary, settlement outcomes and quality counts. Score reads verify the held-out batch and Parquet digest. These integrity checks assume trusted local files. They do not authenticate the filesystem owner.

Only the synthetic demo launcher writes warehouse snapshots. The web service has no ingestion or approval route. The dashboard selects business dates independently of the historical benchmark runs.

## Compose deployment

The database is private to the Compose network. A one-shot seed service waits for PostgreSQL readiness, populates the operations volume and migrates and loads a dedicated demo database. The API starts only after successful seeding. Its database account receives SELECT on the two facts, merchant dimension, batches and quality tables. The Streamlit service waits for API liveness and receives its internal URL. Only the two loopback HTTP ports are published. Both report formats must match the verified publication before download. The operations volume contains the local artifacts and request audit log, while pgdata contains PostgreSQL state. See [deployment commands](docs/DEPLOYMENT.md).

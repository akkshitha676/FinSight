# FinSight operating guide

Run commands from the repository root. Start with the [overview](README.md).

## Operations console

From the repository root in Windows PowerShell with Python 3.13, run

```powershell
python scripts/demo.py
```

The first launch needs access to Python packages. The launcher creates or reuses .venv-web, installs pinned wheels there and prepares seven synthetic dates from December 12 through 18, 2026 under data/operations. It reopens immutable batches on replay. Each date has 10,000 transactions, a SQLite warehouse and a controlled offline report. Select December 18 for the held-out score queue. No external warehouse, Airflow, Java, cloud authentication or Gemini key is needed.

1. Open [FinSight](http://127.0.0.1:8501). Paste the temporary administrator token printed in the private terminal to explore all nine pages. Keep the terminal private and avoid recording it.
2. Choose a date, inspect settlement differences, then open Financial Reports to compare evidence, control flags and pending review before exporting CSV or JSON. The reports are educational simulations. The Pipeline Monitoring page shows batch history and recorded DAG tests. Benchmarks and model comparisons come from historical experiments.
3. Use [Swagger](http://127.0.0.1:8765/docs) and its Authorize dialog with a token to try requests. The [OpenAPI schema](http://127.0.0.1:8765/openapi.json) is public. Sign out before switching roles. Stop both processes with Ctrl+C to invalidate all three tokens.

![FinSight synthetic operations overview](docs/screenshots/overview.png)

[Reconciliation](docs/screenshots/reconciliation.png) | [Model comparison](docs/screenshots/anomalies.png) | [Financial reports](docs/screenshots/reports.png)

### Read-only API

All routes below use GET. Each role inherits the preceding permissions.

| Minimum access | Routes |
| --- | --- |
| Public | /health, /docs, /redoc, /openapi.json |
| Viewer | /me, /dates, /summary, /trend, /merchants, /reconciliation, /quality, /batches, /benchmarks/{name} |
| Analyst | /transactions, /accounts/rolling, /exceptions, /anomalies, /reports, /reports/download |
| Administrator | /audit |

Use day=2026-12-18 for daily queries. Transaction filters include q (ID substring), status, merchant and min_paise. Exceptions accept outcome. Scores accept method and flagged. Download format is csv or json. Benchmark names are models, airflow, postgres, spark and sandbox. Paged collections take limit (1 to 100) and offset (0 to 100000) and return items and has_more. Monetary JSON fields ending in _paise are integers. Clients handling very large values should parse integers losslessly. Charts use rupees for display.

The demo forces SQLite. For separate API development choose FINSIGHT_WEB_BACKEND and configure distinct random role tokens of at least 32 characters in the API process environment. Missing tokens disable their roles. Use a SELECT-only role with FINSIGHT_WEB_DSN for an existing PostgreSQL warehouse. Optional BigQuery reads require the SDK pinned in requirements.txt, explicit Google Cloud project, dataset, location and per-query byte cap settings and authorized ADC. Multiple queries can run per page. Remote reports and scores require matching local artifacts under FINSIGHT_WEB_ROOT. The subsequent audit exercised the PostgreSQL adapter on an isolated PostgreSQL 17.12 server. The BigQuery web adapter remains mock-tested.

```powershell
.\.venv-web\Scripts\python.exe -m uvicorn finsight.web.api:app --host 127.0.0.1 --port 8765 --no-access-log
# In another terminal for a separately configured API
.\.venv-web\Scripts\python.exe -m streamlit run dashboard/app.py --server.address 127.0.0.1 --server.port 8501
```

This local portfolio demonstration has shared role tokens, process-local pseudonyms and a local JSONL event log. It lacks production identity management, TLS, tamper-resistant audit storage and rate limiting. Keep it on loopback, restrict access to the working directory and protect downloaded reports. Sign-out clears the browser session. Restart the demo to rotate credentials. Health indicates process liveness. Check the terminal for port conflicts and rerun preparation if snapshots are absent.

### Reproduce verification

```powershell
python scripts/demo.py --prepare-only
.\.venv-web\Scripts\python.exe -m unittest discover -s tests -p test_web.py
.\.venv-web\Scripts\python.exe -m scripts.browser_smoke
```

The last command needs installed Microsoft Edge. It starts temporary services on 18765 and 18501, uses ephemeral keys, replaces the four screenshot files and shuts both services down. See [verification notes](benchmarks/application-verification.md).

## Local SQLite reconciliation

Working prototype for transaction ingestion, settlement reconciliation and internal audit reporting. The data is entirely synthetic; it contains no actual cardholder data or real bank records. The sample report is an educational internal reconciliation report, NOT an RBI filing or a claim of regulatory compliance.

### Run locally

The standalone SQLite CLI uses the Python 3.10+ standard library.

```bash
python -m unittest discover -s tests -p test_pipeline.py -v
python -m finsight --date 2026-12-18 --count 10000 demo
```

The CLI also supports separate steps:

```bash
python -m finsight --date 2026-12-18 --count 10000 generate
python -m finsight --date 2026-12-18 load
python -m finsight --date 2026-12-18 report
```

Generated files: data/raw/transactions.csv, data/raw/ledger.csv, data/finsight.db, data/report.json.
Use --input, --db and --output to change those locations. On Windows run from the project root in PowerShell or CMD.

### Flow

Synthetic transaction and ledger CSVs -> strict validation -> quarantine invalid records -> atomic daily database commit -> SQL reconciliation view -> JSON financial exception report.

- Monetary values are integers in paise to avoid floating-point errors.
- The database is a local SQLite prototype, not PostgreSQL.
- The SHA-256 digest identifies the exact input pair. An identical replay is skipped. Different inputs for a previously committed date are rejected; a future correction/version workflow will be needed for late settlements.
- Transaction IDs and ledger IDs are unique per business date. Duplicate source IDs are quarantined (first valid row wins); multiple distinct ledger IDs against the same transaction are flagged as duplicate postings. Production handling must explicitly define correction, reversal, partial settlement and multi-currency policy.
- A malformed header or failure during loading rolls back the entire batch. Accepted rows, quarantine rows and batch metadata commit together.
- Reconciliation compares ledger totals with expected approved payment totals; declined payments expect zero settlement.
- Outcome categories are mutually exclusive: MATCHED, MISSING_SETTLEMENT, AMOUNT_MISMATCH, DUPLICATE_POSTING, ORPHAN_LEDGER, UNEXPECTED_SETTLEMENT, NOT_APPLICABLE.
- Reports include counts, amount totals, net and absolute variances (all in paise), quality rejection summaries and transaction-level exceptions. Signed net variance can mask offsetting errors; absolute variance does not.
- The current prototype assumes same-day snapshot reconciliation; settlement lags are out of scope.
- Quarantine payloads contain synthetic data. A production system would require PII minimization, access control and retention rules.

### Files

- finsight/generate.py: deterministic CSV generator and injected failure cases
- finsight/pipeline.py: validation, atomic ingestion and report builder
- sql/schema.sql: relational schema, index and CTE-based reconciliation view
- tests/test_pipeline.py: test coverage for reconciliation, replay, conflict detection, rollback, exact money and date isolation
- benchmarks/sqlite-reconciliation.json: measured local prototype runs
- data/report.json: generated local sample output

## Pandas ETL and PostgreSQL on Windows

Use PowerShell in the repository root with Python 3.13. Skip environment creation and installation if already set up.

```powershell
python -m venv .venv
$py = ".\.venv\Scripts\python.exe"
& $py -m pip install -r requirements.txt
& $py -m pip check
& $py -m unittest discover -s tests -v
& $py -m finsight.phase2 generate --date 2026-12-18 --count 10000
& $py -m finsight.phase2 prepare --date 2026-12-18
& $py -m benchmarks.pandas_etl
```

Skip generate when reusing it. For 100000 or 1000000, use a fresh date or pass the same fresh --root to both commands. Seed defaults to 42. The benchmark creates temporary snapshots and replaces benchmarks/pandas-etl.json. It measures CSV generation and local ETL separately, excluding database operations.

### Snapshot contract

* Raw CSVs live under data/phase2/raw/YYYY-MM-DD. Use UTF-8, the exact headers in finsight/synthetic.py, and INR only. The generator adds one duplicate transaction, one missing account and one fractional settlement per 1,000 transactions. Each complete block also has a missing settlement, one-paise mismatch, duplicate posting, unexpected declined posting, orphan and unsettled decline.
* prepare reads 50,000 rows at a time. Staging retains parsed strings. Values are stripped, statuses uppercased and DD/MM/YYYY or ISO dates normalized to the batch date. Missing required values, bad references, invalid IDs, dates, statuses and amounts go to quarantine with the first reason. The first valid key wins across chunks. Amounts are positive integer paise with up to 18 significant digits. ID sets grow with distinct key count.
* A single rename publishes data/phase2/date=YYYY-MM-DD with staging, quarantine and curated Parquet subdirectories by dataset plus manifest.json. The batch ID hashes the date and five ordered SHA-256 file digests. Replay reuses the snapshot. Changed input for an existing day fails. Keep published files immutable. A schema error aborts preparation.
* PostgreSQL loads curated files in dependency order via COPY. Daily dimension snapshots preserve history. A date row lock serializes concurrent loads. A single transaction covers facts, dimensions, counts and the success audit. Failures roll back and log separately when the connection remains usable. An identical replay logs SKIPPED. A failed database load leaves local files ready for retry.

### PostgreSQL verification and benchmarks

The operator reported 14 tests passed in 4.227 seconds with zero skips on PostgreSQL 17.12. The [sanitized run](benchmarks/postgres-17.json) records independently checked results and selected nodes from all nine plans. The [local ETL measurements](benchmarks/pandas-etl.json) came from separate runs. Each size had as many settlements as transactions.

| Transactions | ETL seconds | PostgreSQL load seconds | Replay ms | Exceptions |
|---:|---:|---:|---:|---:|
| 10,000 | 0.409 | 1.1462 | 70.2 | 50 |
| 100,000 | 1.742 | 15.8605 | 50.5 | 500 |
| 1,000,000 | 16.666 | 169.8641 | 111.8 | 5,000 |

### PostgreSQL plan findings

At one million transactions, exceptions took 6,340.38 ms of instrumented server time. The full merge join used settlement_lookup and fact_transactions_pkey for ordered inputs, scanning one million rows each. The settlement aggregate produced 999,000 groups in 2,252.782 ms including its scan. The join filtered 996,000 rows and emitted 5,000 against an estimate of 990,000. Smaller exception plans used hash joins, with an ordered settlement index scan appearing at 100,000.

Merchant analytics (638.034 ms) used a parallel transaction scan and hash join to 100 merchants. Account windows (464.786 ms) aggregated before sorting. Full-day scans cover almost every transaction, so additional lookup indexes have little demonstrated value here. All nine roots reported zero temporary blocks read or written at 4 MB work_mem. No disk spill was observed. Node times include children and parallel workers overlap.

For repeated exception reads, benchmark storing verified daily exceptions once per immutable batch with statistics on outcome. This could avoid repeated full joins and improve selectivity estimates at the cost of extra writes. For multi-day workloads push date bounds to both inputs before reconciliation. Compare bulk COPY encoding and index maintenance costs separately before attributing the load time to either. These are proposed experiments.

Run this block from the repository root in a fresh PowerShell session. The local role finsight must be able to create schemas in finsight_test on localhost port 5432. The password prompt is masked. The child process inherits temporary PGPASSWORD for libpq. The block clears it on exit. No password file or DSN containing a password is needed.

```powershell
$secret = Read-Host "Local finsight password" -AsSecureString
try {
    $env:PGPASSWORD = [System.Net.NetworkCredential]::new("", $secret).Password
    & .\.venv\Scripts\python.exe -m benchmarks.postgres --sizes 10000 100000 1000000 --repeats 3
    if ($LASTEXITCODE -ne 0) { throw "Verification did not finish" }
} finally {
    Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
    $secret.Dispose()
}
```

If PGPASSWORD is already set for this session, the Python command alone runs the checks. Use --sizes 10000 100000 for a smaller run. The runner always targets finsight_test with a new bench_<uuid> schema per size. It does not use the development DSN or the integration tests' test_<uuid> schemas. They share server resources, so avoid running tests concurrently. Temporary snapshots and schemas are cleaned up on normal completion and handled failures. A forced shutdown can leave the printed schema behind.

Look in the printed benchmarks/runs/<id> directory for summary.json and three JSON plans per completed size. Compare requested sizes with the runs array before treating a report as complete. Only successful sizes enter the summary. Plans alone do not indicate a pass. Output is ignored by Git.

- One ingestion timing includes opening the connection, Parquet reads, COPY, audit and commit. Migration, CSV generation, ETL and statistics collection are excluded. Replay is timed separately.
- Counts and audit events are checked after commit and replay. The independent reference uses curated transaction amounts and seeded failure rules. It checks each exception ID, posting count, expected and posted paise, signed and absolute variances by outcome, daily totals, merchant ranks, rolling totals and quality rates. After the 10,000-row timings, two older days exercise the six-day inclusion and seven-day exclusion boundaries.
- After ANALYZE on the isolated tables, each query sample includes client execution and fetching all rows in milliseconds. Cache state is uncontrolled. Separate EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) executions record server plans for merchant rankings, account windows and exceptions. They add work beyond the timed samples.
- Inspect actual versus estimated rows, sort methods, hash batches and temporary blocks. Full-day aggregation may favor sequential scans. Compare a session-local work_mem change only if there is spill evidence and memory headroom. Test selective date filters and existing date/key indexes before adding more indexes that slow COPY. No query speedup has been measured.

The development CLI uses FINSIGHT_DSN for migrate and load. The integration tests use FINSIGHT_TEST_DSN and skip live tests when it is absent. See .env.example for nonsecret settings. The benchmark command is independent of both variables.

## Google Cloud

**Live Sandbox verified.** The [operator-reported results](benchmarks/bigquery-sandbox.json) cover 10,000 transactions and 10,000 settlements. Direct upload returned COMMITTED and replay returned SKIPPED. All seven checks matched local expectations, including 50 independently verified exceptions and 20 transaction plus 10 settlement rejects. Every analytical dry run estimated under 2 MB. Billing remained disabled. Full Cloud Storage mode has only mock coverage.

### Windows publication permissions

On Python 3.13, private temporary directories used mode 0700. Directory renames and hard links preserved restricted access across Windows accounts. The publisher now uses uniquely named staging directories with normal inherited permissions on Windows, keeping same-volume atomic publication. The Windows verification successfully opened all 39 files in a fresh 10,000-row export. Existing ACLs remain unchanged.

### What runs where

| Command | Behavior |
|---|---|
| export | Local only. Reuses the shared ETL validation and writes Parquet to the selected root under lake/v1/date=YYYY-MM-DD/batch=SHA256. |
| setup | Creates or checks nine tables in an existing dataset. Fails on a schema, clustering, partition or location mismatch. |
| load --mode sandbox | Sends local Parquet files to BigQuery batch load jobs directly. No GCS, streaming or DML. |
| load --mode full | Mirrors all layers to an existing bucket, then uses GCS URI load jobs. |
| dry-run | Requests estimates for seven parameterized SELECT queries without executing them. Requires existing tables. |
| report | Executes bounded analytics and prints samples. Use for multi-day history. |
| verify | Checks a dedicated single-day synthetic dataset against the same independent expectations as the PostgreSQL verifier. |

Raw Parquet preserves the strings parsed from CSV before cleanup. Staging trims whitespace. Quarantine retains invalid records and reasons. Curated files use DATE, INT64 paise, business keys and a batch ID. Local publishing uses hard links on one volume, suitable for NTFS. Full mode writes objects with a zero-generation precondition and compares SHA-256 metadata on a repeated key. Treat the prefix as immutable. The SDK uses Application Default Credentials (ADC). There is no key-file parameter or automatic .env loading.

The warehouse contains fact_transactions, fact_settlements, dim_customers, dim_accounts, dim_merchants, dim_date, quality, batch_claims and batches. All require business_date filters. Transactions cluster by account, merchant and transaction ID. Settlements cluster by transaction and settlement ID. Dimension identifiers and the quality dataset name support lookups. The ETL validates relationships. Settlement orphans remain reportable. GoogleSQL in finsight/google_sql.py uses NUMERIC sums, daily date predicates, dense ranks, a calendar window and a full outer join after grouping postings.

Each date is immutable. A claim precedes data loads. Partition decorators and WRITE_EMPTY protect earlier dates. Jobs use SHA-256 IDs scoped to the destination, date, location, batch, mode and attempt. Retries reattach to existing jobs and advance only past confirmed failed attempts, up to five IDs. The loader checks batch IDs and counts, resumes missing tables and publishes batches last. Supplied queries join this marker to exclude incomplete loads. Direct table readers may see partially loaded data. There is no cross-table transaction. Use one writer per date. Rerun the same load after a transient failure. Investigate conflicting data separately.

### Windows prerequisites

Use Python 3.13, a Google account, the [Google Cloud CLI for Windows](https://cloud.google.com/sdk/docs/install-sdk#windows) including bq, and an existing [BigQuery Sandbox project](https://cloud.google.com/bigquery/docs/sandbox) with no billing account linked. Open BigQuery in the console and verify the Sandbox banner and project ID. The API must be available. Stop if asked to link billing. Sandbox tables and partitions expire after 60 days. Use a recent date and a fresh dataset for the acceptance test.

Your identity needs permission to run jobs on the project and create, read and load tables in the dataset. Creating a dataset also requires bigquery.datasets.create. See [BigQuery permissions](https://cloud.google.com/bigquery/docs/access-control). Keep CLI configuration outside the repository. [Local ADC login](https://cloud.google.com/docs/authentication/set-up-adc-local-dev-environment) stores user authorization in Google's profile directory. Never paste tokens or create a service account key.

### Direct Sandbox walkthrough in PowerShell

After installing the CLI, open a new PowerShell at the repository root. The first block is local only. Keep the same $root and $day for every step, including replay.

On Windows, older snapshots and hard-linked Parquet exports may retain a private temporary directory ACL from the account that prepared them. If reading manifest.json fails with Access denied, use a fresh root as below. The updated publisher inherits the destination folder's access rules. It leaves existing files and permissions unchanged. If the warehouse already exists, skip authentication and setup when your session is already configured.

```powershell
$py = ".\.venv\Scripts\python.exe"
if (!(Test-Path $py)) { python -m venv .venv }
& $py -m pip install -r requirements.txt
& $py -m pip check
$day = [DateTime]::UtcNow.ToString("yyyy-MM-dd")
$root = "data/sandbox-demo-" + [guid]::NewGuid().ToString("N")
Write-Host "Dataset root $root"
if (!(Test-Path "$root/raw/$day")) {
    & $py -m finsight.phase2 generate --root $root --date $day --count 10000 --seed 42
}
& $py -m finsight.cloud export --root $root --date $day
```

Confirm the project is unbilled before continuing. Replace the project placeholder. The CLI and ADC logins are separate. If a dedicated empty US dataset already exists, use its name and skip bq mk. The mk command creates a dataset and setup creates tables only when you run them.

```powershell
$env:FINSIGHT_PROJECT = "replace-with-project-id"
$env:FINSIGHT_DATASET = "finsight_sandbox"
$env:FINSIGHT_LOCATION = "US"
$env:FINSIGHT_MAX_BYTES = "268435456"
gcloud.cmd --version
gcloud.cmd auth login
gcloud.cmd config set project $env:FINSIGHT_PROJECT
gcloud.cmd auth application-default login
bq.cmd --project_id=$env:FINSIGHT_PROJECT --location=$env:FINSIGHT_LOCATION mk --dataset "$($env:FINSIGHT_PROJECT):$($env:FINSIGHT_DATASET)"
& $py -m finsight.cloud setup
```

Stop on any error. The loader runs bounded state checks. The explicit dry run estimates analytical reads after loading.

```powershell
& $py -m finsight.cloud load --mode sandbox --root $root --date $day
& $py -m finsight.cloud load --mode sandbox --root $root --date $day
& $py -m finsight.cloud dry-run --date $day
```

Review estimates before executing the checks.

```powershell
& $py -m finsight.cloud verify --root $root --date $day
& $py -m finsight.cloud report --date $day
```

Expected on a fresh dataset — COMMITTED then SKIPPED, 10,000 transactions, 10,000 settlements, 1,000 accounts, 1,000 customers, 100 merchants, 30 quarantined input records and 50 exceptions. Verification compares counts, daily paise totals, merchant ranks, active account totals, every exception, outcomes and quality rates. Its rolling reference assumes no preceding six days of activity. Keep the dataset dedicated to this demo.

The [query cost controls](https://cloud.google.com/bigquery/docs/best-practices-costs) request an estimate before every SQL execution and set maximum_bytes_billed per query. Unknown or over-limit estimates fail closed. The example cap is 256 MiB per query. Estimated bytes and billed bytes can differ. The cap is not a cumulative budget and does not cover storage, network or load jobs. Sandbox mode selects a transport and cannot guarantee that a project is unbilled.

### Full mode with Cloud Storage

Use a different dataset and an existing bucket in the exact same location. Full mode may incur charges. It needs bucket metadata access, object creation and object reads. No command in this project creates buckets, changes IAM, attaches billing or enables APIs. For each new business date, provide fresh input CSVs and advance $day. Use the same dataset across incremental dates.

```powershell
$env:FINSIGHT_DATASET = "finsight_full"
$env:FINSIGHT_BUCKET = "replace-with-approved-bucket-name"
& $py -m finsight.cloud setup
& $py -m finsight.cloud load --mode full --root $root --date $day
& $py -m finsight.cloud dry-run --date $day
& $py -m finsight.cloud report --date $day
```

## Local PySpark ETL

Verified with real Spark on a single WSL2 host. The two threads in local[2] share a JVM. No distributed cluster performance or scaling was measured.

Pandas remains the default. Both engines use the same five input files, ordered SHA-256 digest, manifest, atomic directory rename and rejection precedence. The manifest now records the producing engine. The loader still accepts older manifests. Use one engine per root and do not mix independently regenerated physical files in the same immutable lake prefix. Different Parquet file boundaries, metadata and row order are expected.

* Input is one UTF-8 CSV per entity with one record per line, as produced by the generator. The Spark reader accepts LF and CRLF, including mixed line endings. Wrong headers and structurally malformed CSV fail the batch. Multiline quoted fields are outside this Spark input contract.
* The local session uses two worker threads, four shuffle partitions, a 2 GiB driver heap and a 512 MiB input split target. Each measured source fits one split. A source ordinal is assigned before joins or shuffles. Spark broadcasts small accepted dimension keys, then a row-number window orders candidates by source position within each key and validity group. An invalid earlier record cannot displace the first valid one.
* Validation preserves original values and reasons for quarantine, normalizes the two accepted date formats and statuses, and casts valid amounts directly from strings to 64-bit integer paise. Orphan settlement references remain available to reconciliation. The date=YYYY-MM-DD snapshot holds staging, curated and quarantine directories with Snappy Parquet parts.
* The parity suite compares every layer as unordered rows, verifies rejection reasons, duplicate resolution, exact money above 2^53, aggregates, conflicts and failed publication. It runs the existing reconciliation SELECT in local SQLite 3.39+ against both outputs, comparing every result and all seven labels. This check uses no live database or cloud connection.

### Measurement method

The runner generates identical input bytes in two fresh directories on WSL's local Linux filesystem. Each engine runs in a fresh Python process, Pandas first. One sample per size with no OS cache control. Total time starts before the first input hash and ends after atomic publication. Startup measures Spark session acquisition. Transformation includes input, validation, physical plan capture, caching and count materialization. Write time includes output projection and Parquet writes. Hashing, teardown and publication make up the residual. CSV generation, interpreter launch, post-run checks and downstream loads are outside the timings.

The runner checks both batch IDs, every accepted and rejected count, curated Parquet row counts and both fact amount sums. It records Spark's pre-cache physical operator trees, shuffle and output partition counts, versions and memory configuration. The default output is benchmarks/spark-runs/pandas-vs-spark.json. Only completed comparisons are included. Check the requested sizes against the completed runs.

### Measured WSL2 results in seconds

[Benchmark artifact with plans and totals](benchmarks/pandas-vs-spark.json). The Windows host had an Intel Core i5-1340P, 12 physical cores, 16 logical processors and about 16 GiB of RAM. WSL saw 7.58 GiB. Each Spark run used local[2] and wrote four curated files per fact and one per dimension.

| Transactions | Pandas transform | Pandas write | Pandas total | Spark startup | Spark transform | Spark write | Spark total |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 10,000 | 0.1589 | 0.0513 | 0.2147 | 5.3103 | 10.5931 | 3.3851 | 20.0839 |
| 100,000 | 0.7551 | 0.2117 | 0.9812 | 5.1961 | 11.6101 | 3.4847 | 20.9880 |
| 1,000,000 | 6.5317 | 1.7932 | 8.4599 | 5.2637 | 23.9770 | 5.6419 | 35.8686 |

Pandas was faster at all three sizes on this machine. Keep it as the local default. Spark plans show broadcast hash joins against the small dimensions and shuffle, sort and window operators for deduplication. The one-million-row run matched both totals at 2,500,703,429,792 transaction paise and 2,500,556,129,558 settlement paise. These figures cover local execution only. The earlier Windows ETL measurements used a different environment.

### Reproduce from Windows PowerShell

The tested setup is Windows 11 with Ubuntu 24.04 on WSL2, Python 3.12.3 inside WSL, PySpark 4.1.4 and a private Amazon Corretto 21 JDK. The [official Spark 4.1.4 overview](https://spark.apache.org/docs/4.1.4/) lists Java 17 or 21 and Python 3.10+. The [PySpark distribution](https://pypi.org/project/pyspark/4.1.4/) includes Python 3.13 support. Keep the Windows .venv for the original workflow. This repository uses the separate Linux environment to run the JVM and Hadoop filesystem locally. No shared Java installation is needed.

Complete the [WSL installation](#isolated-spark-installation) first. Open PowerShell at the repository root. The following commands use its Python and JDK, and write the demo into a fresh ignored directory.

```powershell
wsl.exe --list --verbose
wsl.exe -d Ubuntu --exec sh -c '$HOME/.venvs/finsight-phase4/jdk/bin/java -version'
wsl.exe -d Ubuntu --exec sh -c '$HOME/.venvs/finsight-phase4/bin/python -m pip check'
$sparkPy = wsl.exe -d Ubuntu --exec sh -c 'echo $HOME/.venvs/finsight-phase4/bin/python'
function Invoke-FinSightWSL {
    wsl.exe -d Ubuntu --exec env SPARK_LOCAL_IP=127.0.0.1 $sparkPy @args
    if ($LASTEXITCODE -ne 0) { throw "FinSight WSL command failed" }
}
Invoke-FinSightWSL -m unittest discover -s tests -p test_spark.py -v
$root = "data/spark-" + [guid]::NewGuid().ToString("N")
$day = "2026-12-18"
Invoke-FinSightWSL -m finsight.phase2 generate --root $root --date $day --count 10000 --seed 42
Invoke-FinSightWSL -m finsight.phase2 prepare --root $root --date $day --engine pyspark
Invoke-FinSightWSL -m finsight.phase2 prepare --root $root --date $day --engine pyspark
Get-Content "$root/date=$day/manifest.json"
& .\.venv\Scripts\python.exe -m finsight.cloud export --root $root --date $day
Invoke-FinSightWSL -m benchmarks.pandas_vs_spark --sizes 10000 100000 1000000
```

The second prepare reuses the immutable snapshot without starting Spark. For a Pandas run, use a new root and --engine pandas. Selecting a different engine for an already committed date will reuse matching data. A changed source digest raises a conflict. The Windows export command reads the local Spark snapshot with the Parquet export adapter and requires no network access. Use the existing PostgreSQL or cloud load CLI with the same root only when authorized.

### Isolated Spark installation

These optional commands assume x86-64 Ubuntu with python3, venv, curl, tar and sha256sum. Run them inside Ubuntu from the repo directory only when the environment does not already exist. The checksum is for the tested [Corretto archive](https://docs.aws.amazon.com/corretto/latest/corretto-21-ug/downloads-list.html). A compact Java runtime can omit jdk.incubator.vector, which Spark's launcher requires.

```bash
set -e
v="$HOME/.venvs/finsight-phase4"
test ! -e "$v"
python3 -m venv "$v"
"$v/bin/python" -m pip install -r requirements-spark.txt
curl -fsSL https://corretto.aws/downloads/resources/21.0.13.1.2/amazon-corretto-21.0.13.1.2-linux-x64.tar.gz -o "$v/java.tar.gz"
echo "2aaa2a9a43143b20ff0b28c8d0da27407b97dc40b160d9a2f60a26965815e948  $v/java.tar.gz" | sha256sum -c -
mkdir "$v/jdk"
tar -xzf "$v/java.tar.gz" --strip-components=1 -C "$v/jdk"
"$v/jdk/bin/java" -version
"$v/bin/python" -m pip check
```

## Local Airflow orchestration

The operator separately launched Airflow standalone and manually triggered finsight_daily through the web interface. All eight original tasks succeeded in 8.99 seconds on the running instance. Automatic daily scheduling and Astro Runtime remain unverified. The CLI test evidence below is a separate set of runs.

[Architecture and recovery](ARCHITECTURE.md) · [DAG](dags/finsight_daily.py) · [Sanitized runs, task timings and logs](benchmarks/airflow-verification.json)

The [Airflow prerequisites](https://airflow.apache.org/docs/apache-airflow/3.4.1/installation/prerequisites.html) support Python 3.12 and WSL2. This installation uses Apache Airflow 3.4.1 on Ubuntu 24.04 with Python 3.12.3. The independent virtual environment lives at ~/.venvs/finsight-airflow. The Windows and Spark environments have separate dependencies.

### Verified execution

Five real CLI runs used airflow dags test, local SQLite and the actual operators. No running scheduler, external warehouse, Docker or Astro runtime was used. Durations below are individual Airflow task-instance seconds. They exclude unrelated CLI and metadata initialization time.

| Case | Business date UTC | Process | Gate | Load | Reconcile | Result |
|---|---|---:|---:|---:|---:|---|
| Pandas first | 2026-12-14 | 0.3152 | 0.0773 | 0.1513 | 0.0633 | COMMITTED |
| Same interval | 2026-12-14 | 0.0800 | 0.0935 | 0.0691 | 0.1252 | SKIPPED |
| Zero rejection limit | 2026-12-15 | 0.2909 | 0.0954 | blocked | blocked | Failed as intended |
| Corrected limit | 2026-12-15 | 0.0368 | 0.0473 | 0.1945 | 0.0558 | COMMITTED |
| PySpark local[2] | 2026-12-16 | 17.6839 | 0.1193 | 0.3372 | 0.0982 | COMMITTED |

Each success verified one batch, 10,000 transactions, 10,000 settlements and 50 exceptions. The failed gate detected 20 rejected transaction rows out of 10,020. It failed on attempt one by design. All four successors were upstream_failed with zero attempts. No warehouse or report was created for that day until the corrected run. The callback logged the failure. Transient retry scheduling has not been exercised.

### Start the web interface from Windows PowerShell

Complete the [Airflow installation](#fresh-installation-only) and migrate the local metadata before starting the UI. Use a terminal you can keep open. The wrapper sets the API host to 127.0.0.1 and the port to 8080. It also disables examples, limits parallelism and sets a dedicated Airflow home. The first standalone startup may display a generated local admin password. Keep it private. If a password was already generated, Airflow indicates the local file under its home. Never send it or copy it into this project.

```powershell
wsl.exe -d Ubuntu --exec bash scripts/airflow-local.sh airflow standalone
```

Open [http://localhost:8080](http://localhost:8080) in your browser and sign in as admin. Search for finsight_daily. It starts paused. Unpausing enables daily scheduling and may schedule the latest completed interval. Use Ctrl+C in the terminal to stop standalone. Standalone starts multiple services and uses local metadata for development.

### Run isolated checks without starting the UI

```powershell
wsl.exe -d Ubuntu --exec bash scripts/airflow-local.sh airflow dags list --local
wsl.exe -d Ubuntu --exec bash scripts/airflow-local.sh python -m unittest discover -s tests -p test_airflow.py -v
wsl.exe -d Ubuntu --exec bash scripts/airflow-local.sh python -m benchmarks.airflow_local --spark
```

The last command creates an isolated evidence directory under ~/.local/share/finsight-airflow/evidence and a new ignored JSON file under benchmarks/airflow-runs. It deliberately expects one failure and checks its consequences. Omit --spark on a machine without PySpark installed. The harness uses its own metadata, so these test runs will not appear in the standalone UI.

### Parameters, scheduling and backfills

The daily UTC timetable always processes the start date of the completed interval. For example, a manual test at 2026-12-15T00:00:00Z covers December 14. In the UI, set engine to pandas or pyspark, count to an integer from 10 to 1,000,000, max_reject_rate to a fraction (default 0.01 per dataset) and min_settlement_ratio to a fraction (default 0.95). The default count is 10,000. Very small samples can fail the quality threshold due to the injected errors. Keep engine and count stable for a given date. Use a separate work directory to compare engines on the same day.

For an explicit scheduler backfill, keep standalone running, enable the DAG and run this preview from a second PowerShell in the project root. Review the dates before removing --dry-run. Automatic catchup is off.

```powershell
wsl.exe -d Ubuntu --exec bash scripts/airflow-local.sh airflow backfill create --dag-id finsight_daily --from-date 2026-12-10 --to-date 2026-12-12 --max-active-runs 1 --reprocess-behavior none --dry-run
```

### Environment and optional integrations

- Default storage is ~/.local/share/finsight-airflow/financial-data. Override FINSIGHT_WORKDIR with a trusted absolute WSL path. FINSIGHT_AIRFLOW_HOME overrides the local metadata home. FINSIGHT_SPARK_PYTHON points to the Spark interpreter. Set these in WSL before starting services. The wrapper does not load .env files.
- FINSIGHT_WAREHOUSE defaults to local. To use an already migrated PostgreSQL database, set postgres and supply FINSIGHT_DSN through the worker environment or a secret manager. The existing PostgreSQL adapter handles transactions and replay. Localhost in WSL may differ from Windows localhost.
- For a separately authorized BigQuery integration, use bigquery with existing BigQuery tables and the project, dataset, location and byte cap variables documented above. Install google-cloud-bigquery==3.47.2 in the worker environment alongside the Airflow pin and use worker ADC. This path uses direct Parquet loads. The deployment owns authentication. No Google access is required for the default DAG.
- SQL reconciliation and reports use the selected target. The supplied workflow does not migrate external databases or enable cloud APIs. Cloud Storage remains outside this DAG.

### Fresh installation only

On another Ubuntu WSL2 machine with Python 3.12 and venv, run from the repository root inside Ubuntu. The [official constrained installation](https://airflow.apache.org/docs/apache-airflow/stable/start.html) comes first. The second install keeps Airflow pinned while adding the ETL dependencies.

```bash
set -e
v="$HOME/.venvs/finsight-airflow"
test ! -e "$v"
python3 -m venv "$v"
"$v/bin/python" -m pip install apache-airflow==3.4.1 --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt
"$v/bin/python" -m pip install -r requirements-airflow.txt
"$v/bin/python" -m pip check
bash scripts/airflow-local.sh airflow db migrate
```

### Optional Astro CLI project

[Astro Runtime 3.4-2](https://www.astronomer.io/docs/astro/runtime-release-notes) includes Airflow 3.4.1 and supports Python 3.13–3.14. Its default Python differs from the local WSL setup. The project is prepared for the [Astro CLI Docker workflow](https://www.astronomer.io/docs/astro/cli/astro-dev-start). Docker and Astro have not been installed or run here. Use this only with a separately approved local Docker environment and Astro CLI. Stop standalone first to free port 8080.

```powershell
& .\.venv\Scripts\python.exe scripts/prepare_astro.py
Set-Location astro
astro dev start
astro dev parse
astro dev ps
# After testing
astro dev stop
```

The preparation script copies only the local Pandas DAG and required code and SQL into the Astro context. Rerun it after editing those sources. Local Astro outputs under include/state are ignored. No deployment command is required.

## Synthetic anomalies and educational reporting

**Educational simulation only.** The outputs are not official RBI CIMS submissions, certified regulatory compliance, real fraud detection results or evidence of OFSAA experience. Every publication requires human review. All measurements below use generated data.

[Experiment results and score samples](benchmarks/anomaly-detection.json) · [JSON sample](examples/financial-report/report.json) · [CSV sample](examples/financial-report/report.csv) · [Airflow evidence](benchmarks/airflow-reporting.json) · [Reporting policy](config/financial_report.yaml)

### Reproduce locally from PowerShell

Install requirements.txt in the core environment to include scikit-learn and PyYAML. Run the following from the repository root. The commands operate offline.

```powershell
$py = ".\.venv\Scripts\python.exe"
& $py -m unittest discover -s tests -p test_reporting.py -v
& $py -m finsight.phase6 demo --date 2026-12-18 --count 10000
& $py -m finsight.phase6 experiment --date 2026-12-18 --count 10000 --seed 73
& $py -m finsight.phase6 report --date 2026-12-18 --rules config/financial_report.yaml
Get-Content data/phase6/publications/2026-12-18/*/report.json
```

The demo builds the daily synthetic warehouse and trains with generator seed 42. The experiment command runs a second synthetic population. Under data/phase6/experiments/<day>/seed-<seed>, metrics.json records versions, thresholds, parameters, split dates, source and label hashes, results and timings. scores.parquet contains transaction-level held-out scores and flags. account_features.parquet contains opening profiles for active accounts. Repeating an experiment replaces its metrics and scores. Use a new --root for another volume or generator configuration. The checked-in results include score ranges and a small sample, excluding bulk data.

### Synthetic experiment design

Behavioral mode injects unusually large amounts, concentrated account velocity, merchant bursts and unusual account/merchant combinations with elevated amounts. The sidecar behavior_labels.csv records scenarios for valid transaction IDs. The existing reconciliation cases and malformed records are generated separately. A behavioral event is settled at its modified amount. The generator produces the standard inputs when this mode is off.

Each seed produced 120,000 accepted transactions across 12 synthetic days. The test prevalence was 420 of 20,000 (2.1%). The split was fixed in chronological order.

| Window | December 2026 | Rows | Use |
|---|---|---:|---|
| Training | 7–14 | 80,000 | Unlabeled Isolation Forest fit, including injected anomalies |
| Validation | 15–16 | 20,000 | Select the maximum-F1 threshold separately per method |
| Held out | 17–18 | 20,000 | Final evaluation only |

[SQL windows](sql/behavior_features.sql) and [Pandas feature engineering](finsight/anomaly.py) compute prior counts, prior amount mean and standard deviation, trailing 24-hour spend, account and merchant activity in the previous five minutes, amount deviations and historical account/merchant affinity. Separate daily account profiles include seven-day totals. Only the current amount and past observations are allowed. The test stream updates history as events arrive. No identifier, label, anomaly name, settlement outcome or future aggregate enters the fit.

The statistical rule takes the maximum of scaled positive amount deviation, account velocity, merchant velocity and deviation at a new merchant. Isolation Forest uses 120 trees, 512 samples per tree, model seed 42, one job and negative score_samples so higher values indicate higher anomaly scores. Generator seed 73 changes the population while keeping the model seed fixed.

### Measured synthetic held-out performance

PR-AUC uses trapezoidal integration of the precision-recall curve. Average precision is reported separately in the artifact. Matrix order is TN, FP, FN, TP.

| Seed | Method | Precision | Recall | F1 | PR-AUC | TN / FP / FN / TP |
|---:|---|---:|---:|---:|---:|---|
| 42 | Rules | 0.5831 | 0.6262 | 0.6039 | 0.5836 | 19,392 / 188 / 157 / 263 |
| 42 | Isolation Forest | 0.6018 | 0.4857 | 0.5375 | 0.5396 | 19,445 / 135 / 216 / 204 |
| 73 | Rules | 0.5687 | 0.6405 | 0.6025 | 0.5632 | 19,376 / 204 / 151 / 269 |
| 73 | Isolation Forest | 0.4865 | 0.5143 | 0.5000 | 0.4940 | 19,352 / 228 / 204 / 216 |

| Seed | Transaction features | Forest fit | Forest inference | Rule inference |
|---:|---:|---:|---:|---:|
| 42 | 3.4932 s | 1.3657 s | 0.2733 s | 0.0049 s |
| 73 | 5.5145 s | 1.3416 s | 0.2571 s | 0.0058 s |

Inference covers the 20,000 test rows. Fit excludes threshold selection. The fixed rules require no model fit. These are individual local measurements, excluding input generation, daily account output and publication.

Rules had higher recall, F1 and PR-AUC on both seeds. Isolation Forest caught only 3/60 and 5/60 unusual account-pattern events versus 17/60 and 20/60 for rules. It also produced 135 and 228 false positives. Retain the rule baseline for comparisons. Neither method is suitable for automated decisions. The scenarios have artificial frequencies and evenly spaced event times, the same generator supplies every split, and the fixed rules reflect the injected patterns. A second seed does not establish external validity. The experiment holds the synthetic rows in memory. Use the tested 10,000-per-day configuration on this laptop.

### Controlled publication

The [YAML rules](config/financial_report.yaml) set a high-value threshold, an absolute settlement variance alert, rejection-rate alerts, an exception-volume alert and minimum accepted volume. Mandatory source and human-review controls cannot be disabled. Alerts highlight review needs. Broken report identities or source integrity checks prevent publication.

The sample for December 18 has 10,000 transactions, 9,980 approvals, 10,000 settlements, 30 rejected rows and 50 exceptions. Approved value was 2,304,557,073 paise and posted value was 2,307,904,452 paise. Their difference was +3,347,379 paise and absolute variance was 8,439,587 paise. On that day the rules flagged 230 events and Isolation Forest flagged 170. These flags are distinct from the 50 settlement exceptions.

The local publisher checks warehouse and Parquet totals, date and batch identity, regenerated reconciliation and score provenance. It emits a paired report.json and report.csv under publications/<day>/<digest>. Control success confirms arithmetic and lineage only. Human review remains PENDING. Use report --without-scores for a compatible local SQLite warehouse with no model outputs. External report publication has not been verified.

### Explanation providers

Offline mode is deterministic and requires no API key. Verified counts and amounts are rendered with pointers to their source fields. The optional provider can prioritize evidence. Arbitrary text, invented values, unknown keys, timeouts and provider errors fall back to offline rendering. It cannot change financial records or decide compliance. Only mocked Gemini tests have run.

If separately authorized for an eligible no-cost model, follow the [Gemini API key instructions](https://ai.google.dev/gemini-api/docs/api-key) and [generateContent reference](https://ai.google.dev/api/generate-content). Confirm account terms and quota first. Do not enable billing or share a key. The optional command below sends four synthetic aggregates externally. Skip it to stay fully offline. It uses a dedicated process variable and no Google ADC.

```powershell
$env:FINSIGHT_GEMINI_MODEL = Read-Host "Approved Gemini model ID"
$secret = Read-Host "Temporary Gemini API key" -AsSecureString
try {
    $env:FINSIGHT_GEMINI_KEY = [System.Net.NetworkCredential]::new("", $secret).Password
    & .\.venv\Scripts\python.exe -m finsight.phase6 report --provider gemini --date 2026-12-18
} finally {
    Remove-Item Env:FINSIGHT_GEMINI_KEY -ErrorAction SilentlyContinue
    $secret.Dispose()
}
```

### Optional Airflow tasks

The initial Airflow evidence covers eight tasks. The expanded graph adds anomaly_detection and educational_report between report and audit. Both record a disabled event unless enabled. For a fresh interval use the following parameters with the default local warehouse.

```json
{"engine":"pandas","count":10000,"anomalies":true,"educational":true}
```

Enabling anomalies selects the new generator and requires at least 1,000 transactions. Use a fresh work directory for an existing date. The Airflow evaluation reconstructs eight training days and two validation days before the selected business day and scores only that day. It uses independent synthetic history, not the previous production ledger. An educational packet can also be requested alone. Publication requires the local warehouse and uses the offline provider.

```powershell
wsl.exe -d Ubuntu --exec bash scripts/airflow-local.sh python -m benchmarks.airflow_local --spark --phase6
```

The extended verification ran six real local DAG tests, including Spark, replay, the intentional quality failure and recovery. The reporting test on the December 17 interval completed all ten tasks, with 7.8244 s for anomaly evaluation and 0.2079 s for educational publication. The harness verified a pending human review, offline explanation and 50 exceptions. No scheduler, Astro, Gemini or live external warehouse execution is claimed for these DAG tests.

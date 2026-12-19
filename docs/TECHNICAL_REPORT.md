# Engineering review

## Data contract

The generator emits INR transactions, settlements and three dimensions. A SHA-256 fingerprint over the date and ordered input files identifies a batch. Pandas bounds CSV reads by chunk and retains identifier sets in memory. PySpark uses explicit schemas, ordered windows and dimension lookups. Both use first-valid-row deduplication and retain unmatched settlements for reconciliation. Parity tests compare exact unordered staging, curated and rejected rows, failure reasons, batch identity, integer values above 2^53 and all seven reconciliation outcomes. The tested Spark reader expects one generated record per line.

The publisher fingerprints inputs again before renaming the finished directory. Windows work directories inherit the destination ACL. SQLite closes the daily database before exclusive hard-link publication. PostgreSQL locks a date row, loads the facts and dimensions in one transaction and records failed attempts separately. Sandbox uses immutable partition loads and a final publication marker. A conflicting snapshot needs an explicit correction process. Trusted local files and same-volume publication are assumptions.

## Read and reporting boundaries

FastAPI binds query values, limits page sizes and applies role checks independently of Streamlit. PostgreSQL uses a read-only transaction and a statement timeout. The dashboard converts integer paise to rupees for display. Model labels remain outside features. The offline explanation provider orders facts and deterministic templates render amounts. A report must match the publication digest, batch, summary, outcome groups, quality records and companion CSV before either download is served. A new negative test verifies that a changed CSV blocks both formats.

Trade-offs include repeated verification work on reads, local role tokens instead of individual identities, local audit retention, and no cryptographic signing of the source filesystem. The demo shares a pinned Python environment across web components for reproducibility, increasing image size. Spark and Airflow stay in separate environments.

## Measured results

Windows passed 41 core and 11 API checks with eight environment-dependent skips. The isolated WSL2 suites passed two Spark, nine Airflow and twelve reporting tests. The independent Windows PostgreSQL suite passed six overlapping ETL tests and three database integration tests. These suites should not be added as distinct test cases.

Docker Engine 29.7.2 and Compose 5.4.0 were available inside WSL. The first builds from the mounted Windows tree were stopped during slow context collection. A Linux staging directory containing only deployment files was used for the successful build. The database, API and dashboard passed health checks. HTTP checks verified the PostgreSQL source, seven dates, 10,000 transactions and 50 report exceptions for December 18, model evidence, score availability and viewer detail denial. The temporary project and its volumes were removed. Volume persistence across a cold restart was not measured. Browser interaction and phone-width rendering were exercised on the separate SQLite deployment.

At one million transactions the recorded PostgreSQL 17.12 run ingested in 169.8641 seconds and replayed in 111.8 ms. All 5,000 exceptions matched the independent result. The instrumented exception plan took 6,340.38 ms. Ordered transaction and settlement index scans fed a merge join. The planner estimated 990,000 output rows versus 5,000 actual. None of nine plan roots showed temporary block reads or writes. There is no measured justification here for adding another broad index or increasing work_mem.

A [separate experiment](../benchmarks/reconciliation-17.json) ran on an isolated Windows PostgreSQL 17.12 instance. A temporary table captured 500 exceptions for 100,000 synthetic transactions. Five alternating fetch pairs matched row for row. Median elapsed fetch time was 147.098 ms from the view and 1.961 ms from the snapshot. The single build took 128.170 ms and the table used 73,728 bytes. These are warm single-client reads, including Python retrieval. They cannot be compared directly with instrumented EXPLAIN times. A persistent cache would need transactional population, recovery, retention and invalidation by batch and rule version. The application keeps the view until those costs and concurrency are tested.

At one million rows, WSL2 local[2] Spark took 35.8686 seconds versus 8.4599 for Pandas. Startup alone took 5.2637 seconds. This machine favored Pandas for the measured workloads. No cluster extrapolation follows. Held-out synthetic F1 favored the statistical baseline on both seeds. See [the project overview](../README.md) for evidence links and verification boundaries.

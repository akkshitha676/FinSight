# Local setup and verification

Work from the repository root. Only synthetic data is supported. Use a trusted loopback host, keep tokens private and use one deployment at a time. The dashboard uses port 8501 and the API uses 8765.

## Windows PowerShell

Python 3.13 and Git are sufficient for the default demo. The bootstrap creates .venv-web and installs the pinned web requirements. Use a separate environment for the core suite and optional Google client libraries.

```powershell
python scripts/demo.py
# After Ctrl+C
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m pip check
.\.venv\Scripts\python.exe -m unittest discover -s tests -p "test_[!w]*.py"
.\.venv-web\Scripts\python.exe -m unittest discover -s tests -p test_web.py
.\.venv-web\Scripts\python.exe -m scripts.browser_smoke
```

The browser test needs installed Edge and regenerates the four images under docs/screenshots. The test uses ports 18765 and 18501. Start with `python scripts/demo.py --prepare-only` if no demo data exists.

## Linux and WSL

Use a separate checkout in the Linux filesystem to avoid sharing virtual environments with Windows. Python 3.13 with venv is needed for the combined checks. Python 3.12 is used for the separate Spark and Airflow environments.

```bash
python3.13 scripts/demo.py
# After Ctrl+C
python3.13 -m venv .venv-ci
.venv-ci/bin/python -m pip install -r requirements.txt -r requirements-web.txt ruff==0.16.2
.venv-ci/bin/python -m pip check
.venv-ci/bin/ruff check --select F,E9 .
.venv-ci/bin/python -m unittest discover -s tests -v
```

See [Spark setup](../RUNBOOK.md#local-pyspark-etl) and [Airflow setup](../RUNBOOK.md#local-airflow-orchestration) for the isolated Ubuntu environments. With the existing WSL environments run these commands from PowerShell.

```powershell
wsl.exe -d Ubuntu --exec bash -c 'SPARK_LOCAL_IP=127.0.0.1 $HOME/.venvs/finsight-phase4/bin/python -m unittest discover -s tests -p test_spark.py'
wsl.exe -d Ubuntu --exec bash scripts/airflow-local.sh python -m unittest discover -s tests -p test_airflow.py
wsl.exe -d Ubuntu --exec bash scripts/airflow-local.sh python -m unittest discover -s tests -p test_reporting.py
```

## Docker Compose

Use Ubuntu Bash with an existing local Docker Engine and Compose plugin. Prefer a Linux checkout. Set two distinct, private database passwords and keep them in a password manager for reuse with the persistent volumes. Enter them only at the hidden prompts. Generate fresh session keys in the launching shell. Do not save the resolved Compose configuration or publish container inspection output.

```bash
read -rsp 'Demo database password: ' POSTGRES_PASSWORD
echo
read -rsp 'Demo reader password: ' READER_PASSWORD
echo
export POSTGRES_PASSWORD READER_PASSWORD
export FINSIGHT_VIEWER_TOKEN="$(openssl rand -hex 32)"
export FINSIGHT_ANALYST_TOKEN="$(openssl rand -hex 32)"
export FINSIGHT_ADMINISTRATOR_TOKEN="$(openssl rand -hex 32)"
docker compose config -q
docker compose up --build --wait --wait-timeout 300
docker compose ps
# In a private terminal only
printf '%s\n' "$FINSIGHT_ADMINISTRATOR_TOKEN"
```

Open http://127.0.0.1:8501 and sign in with the generated token. The seed job prepares seven days and loads PostgreSQL. The API uses a separate SELECT role. The dashboard receives the internal API URL only. The database has no published port. Named volumes pgdata and operations persist on `docker compose down`. Use the same database password on restart. Environment variables remain readable to Docker administrators.

```bash
docker compose down
unset POSTGRES_PASSWORD READER_PASSWORD FINSIGHT_VIEWER_TOKEN FINSIGHT_ANALYST_TOKEN FINSIGHT_ADMINISTRATOR_TOKEN
```

For an isolated check run `bash scripts/compose_smoke.sh` with those ports free. It creates a random project, checks warehouse-backed HTTP results and removes its own project volumes on exit. It does not remove the regular demo volumes.

## Optional live checks

Hosted checks use a fresh PostgreSQL service and mocked Google clients. They require no personal keys. Keep live cloud checks outside CI. On Windows, the isolated experiment `.\.venv\Scripts\python.exe -m benchmarks.reconciliation` uses the installed PostgreSQL 17 binaries, a random port and a disposable cluster. Set FINSIGHT_PG_BIN for another installation directory. It creates a temporary bootstrap password solely for initdb and discards it before starting the server.

For the existing finsight_test database, use a private PowerShell process. The tests create and remove unique schemas. The role needs permission to create schemas. These commands never print the password.

```powershell
$login = Get-Credential -UserName finsight -Message 'Local PostgreSQL test role'
try {
    $env:PGPASSWORD = $login.GetNetworkCredential().Password
    $env:FINSIGHT_TEST_DSN = 'host=localhost port=5432 dbname=finsight_test user=finsight'
    .\.venv\Scripts\python.exe -m unittest discover -s tests -p test_etl_warehouse.py -v
} finally {
    Remove-Item Env:PGPASSWORD, Env:FINSIGHT_TEST_DSN -ErrorAction SilentlyContinue
    Remove-Variable login
}
```

For a previously authorized unbilled BigQuery Sandbox with existing tables, matching local raw and curated data and valid ADC, enter the original batch details. Do not run setup or load to verify an existing batch. The last command executes capped queries. The original verification assumes an isolated synthetic day. Expired Sandbox partitions may be unavailable.

```powershell
$env:FINSIGHT_PROJECT = Read-Host 'Existing sandbox project ID'
$env:FINSIGHT_DATASET = Read-Host 'Existing dataset ID'
$env:FINSIGHT_LOCATION = Read-Host 'Existing dataset location'
$env:FINSIGHT_MAX_BYTES = '268435456'
$day = Read-Host 'Previously loaded date YYYY-MM-DD'
$root = Read-Host 'Original local dataset root'
.\.venv\Scripts\python.exe -m finsight.cloud dry-run --date $day
if ($LASTEXITCODE -eq 0) {
    .\.venv\Scripts\python.exe -m finsight.cloud verify --root $root --date $day
}
```

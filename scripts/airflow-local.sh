#!/usr/bin/env bash
# Run with bash from WSL. Keep all mutable Airflow state outside the checkout.
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
export AIRFLOW_HOME="${FINSIGHT_AIRFLOW_HOME:-$HOME/.local/share/finsight-airflow}"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=True
export AIRFLOW__API__HOST=127.0.0.1
export AIRFLOW__API__PORT=8080
export AIRFLOW__CORE__PARALLELISM=2
export AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK=False
export FINSIGHT_WORKDIR="${FINSIGHT_WORKDIR:-$AIRFLOW_HOME/financial-data}"
export FINSIGHT_SPARK_PYTHON="${FINSIGHT_SPARK_PYTHON:-$HOME/.venvs/finsight-phase4/bin/python}"
export PYTHONPATH="$PWD"
source "$HOME/.venvs/finsight-airflow/bin/activate"
exec "$@"

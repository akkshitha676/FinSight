"""Daily local-first financial workflow using the Airflow 3 public task API."""
import json
import logging
import os
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk.exceptions import AirflowFailException
from airflow.sdk import DAG, Param, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable

LOG = logging.getLogger("airflow.task.finsight")


def notify_failure(context):
    ti = context["ti"]
    LOG.error("finsight_failure %s", json.dumps(dict(task=ti.task_id, run=ti.run_id, try_no=ti.try_number)))


def run_stage(stage):
    from finsight.workflow import InvalidBatch, execute, interval_day, write_json

    context = get_current_context()
    ti = context["ti"]
    day = interval_day(context["data_interval_start"], context["data_interval_end"])
    root = Path(os.environ["FINSIGHT_WORKDIR"]).resolve()
    target = os.getenv("FINSIGHT_WAREHOUSE", "local")
    params = context["params"]
    event = dict(stage=stage, day=day, engine=params["engine"], warehouse=target,
                 count=params["count"], run_id=ti.run_id, attempt=ti.try_number)
    try:
        result = execute(stage, root, day, params, target)
        event.update(status="success", **result)
    except Exception as exc:
        event.update(status="error", error_type=type(exc).__name__)
        if isinstance(exc, InvalidBatch):
            event["reason"] = str(exc)
            raise AirflowFailException(str(exc)) from exc
        raise
    finally:
        import hashlib
        run_key = hashlib.sha256(ti.run_id.encode()).hexdigest()
        write_json(root / "audit" / day / run_key / f"{stage}-{ti.try_number}.json", event)
        LOG.info("finsight_event %s", json.dumps(event, sort_keys=True))


with DAG(
    dag_id="finsight_daily",
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False, max_active_runs=1, dagrun_timeout=timedelta(hours=2),
    default_args=dict(retries=2, retry_delay=timedelta(minutes=1), retry_exponential_backoff=True,
                      max_retry_delay=timedelta(minutes=5), execution_timeout=timedelta(minutes=30),
                      on_failure_callback=notify_failure),
    params=dict(anomalies=Param(False, type="boolean"), educational=Param(False, type="boolean"),
                engine=Param("pandas", enum=["pandas", "pyspark"], type="string"),
                count=Param(10000, type="integer", minimum=10, maximum=1000000),
                max_reject_rate=Param(0.01, type="number", minimum=0, maximum=1),
                min_settlement_ratio=Param(0.95, type="number", minimum=0, maximum=1)),
    tags=["finsight", "daily"],
) as dag:
    from finsight.workflow import STAGES

    previous = None
    for name in STAGES:
        current = task(task_id=name, do_xcom_push=False)(run_stage)(name)
        if previous is not None:
            previous >> current
        previous = current

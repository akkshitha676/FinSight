"""Run the actual Airflow CLI against fresh local metadata and verify persisted task states."""
import json
import argparse
import os
import sqlite3
import subprocess
import sys
import uuid
from contextlib import closing
from pathlib import Path

from finsight.workflow import STAGES


def check(ok, message):
    if not ok:
        raise RuntimeError(message)


def read_run(home, timestamp):
    with closing(sqlite3.connect(home / "airflow.db")) as db:
        db.row_factory = sqlite3.Row
        run = db.execute("""SELECT run_id,state,data_interval_start,data_interval_end
            FROM dag_run WHERE dag_id='finsight_daily' ORDER BY id DESC LIMIT 1""").fetchone()
        check(run is not None, f"No persisted run for {timestamp}")
        tasks = db.execute("""SELECT task_id,state,try_number,round(duration,4) AS seconds
            FROM task_instance WHERE dag_id='finsight_daily' AND run_id=?""", (run["run_id"],))
        return dict(**dict(run), tasks={row["task_id"]: dict(row) for row in tasks})


def main():
    from importlib.metadata import version
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--spark", action="store_true", help="Also exercise the external local Spark engine")
    parser.add_argument("--phase6", action="store_true", help="Also exercise offline anomaly and publication tasks")
    options = parser.parse_args()
    home = Path(os.environ["AIRFLOW_HOME"]) / "evidence" / uuid.uuid4().hex
    home.mkdir(parents=True)
    root = home / "financial-data"
    env = dict(os.environ, AIRFLOW_HOME=str(home), FINSIGHT_WORKDIR=str(root),
               FINSIGHT_WAREHOUSE="local", AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=f"sqlite:///{home}/airflow.db")
    print("Private run logs:", home, flush=True)

    def cli(label, *args):
        with (home / f"{label}.log").open("w") as log:
            return subprocess.run([sys.executable, "-m", "airflow", *args],
                                  env=env, stdout=log, stderr=subprocess.STDOUT, timeout=600).returncode

    check(cli("migrate", "db", "migrate") == 0, "Metadata migration failed")
    evidence = dict(airflow=version("apache-airflow"), python=sys.version.split()[0],
                    mode="airflow dags test, in-process task execution, local SQLite, no scheduler",
                    runs=[])
    cases = [("first", "2026-12-15T00:00:00+00:00", "COMMITTED"),
             ("replay", "2026-12-15T12:00:00+00:00", "SKIPPED"),
             ("blocked", "2026-12-16T00:00:00+00:00", None),
             ("recovered", "2026-12-16T12:00:00+00:00", "COMMITTED")]
    if options.spark:
        cases.append(("spark", "2026-12-17T00:00:00+00:00", "COMMITTED"))
    if options.phase6:
        cases.append(("phase6", "2026-12-18T00:00:00+00:00", "COMMITTED"))
    for label, timestamp, expected in cases:
        conf = dict(count=10000, engine="pyspark" if label == "spark" else "pandas",
                    max_reject_rate=0.01 if expected else 0)
        if label == "phase6":
            conf.update(anomalies=True, educational=True)
        code = cli(label, "dags", "test", "finsight_daily", timestamp, "--conf", json.dumps(conf))
        result = read_run(home, timestamp)
        result.update(case=label, parameters=conf, exit_code=code)
        day = result["data_interval_start"][:10]
        print(label, day, result["state"], code, flush=True)
        check(day == {"15": "2026-12-14", "16": "2026-12-15", "17": "2026-12-16", "18": "2026-12-17"}[timestamp[8:10]],
              "Unexpected interval")
        states = {k: v["state"] for k, v in result["tasks"].items()}
        check(set(states) == set(STAGES), str(states))
        events = [json.loads(p.read_text()) for p in (root / "audit" / day).glob("*/*.json")]
        events = [event for event in events if event["run_id"] == result["run_id"]]
        result["events"] = sorted(events, key=lambda e: STAGES.index(e["stage"]))
        db_path = root / "warehouse" / f"{day}.sqlite"
        if expected:
            check(code == 0 and result["state"] == "success" and set(states.values()) == {"success"}, str(states))
            check(any(e.get("load_status") == expected for e in events), "Load status mismatch")
            with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)) as db:
                counts = {k: db.execute(f"SELECT COUNT(*) FROM {k}").fetchone()[0]
                          for k in ("batches", "fact_transactions", "fact_settlements")}
            check(list(counts.values()) == [1, 10000, 10000], str(counts))
            report = json.loads((root / "results" / "local" / day / "report.json").read_text())
            check(report["exceptions"] == 50, "Unexpected exception total")
            result.update(counts=counts, exceptions=report["exceptions"])
            if label == "phase6":
                publication = next((root / "publications" / day).glob("*/report.json"))
                packet = json.loads(publication.read_text())
                check(packet["controls"] == "PASSED" and packet["behavioral_review"]
                      and packet["human_review"] == "PENDING" and packet["explanation"]["provider"] == "Offline"
                      and packet["totals"]["exceptions"] == 50, "Unverified educational report")
                result.update(publication=publication.parent.name)
        else:
            check(result["state"] == "failed" and states["quality_gate"] == "failed", str(states))
            check(all(states[k] == "upstream_failed" for k in STAGES[4:]), str(states))
            check(any(e.get("error_type") == "InvalidBatch" for e in events), "Missing failure audit")
            check(not db_path.exists() and not (root / "results" / "local" / day).exists(),
                  "Unexpected output following gate failure")
            result["warehouse_created"] = False
        evidence["runs"].append(result)
    path = Path("benchmarks/airflow-runs") / (home.name + ".json")
    path.parent.mkdir(exist_ok=True)
    path.write_text(json.dumps(evidence, indent=2) + "\n")
    print("Evidence:", path)


if __name__ == "__main__":
    main()

"""Read only batch-matched aggregate publications and allowlisted evidence."""
import hashlib
import json
from pathlib import Path

from .store import Missing, read_json

BENCH = Path(__file__).resolve().parents[2] / "benchmarks"


def benchmark(name):
    names = {"models": "anomaly-detection.json", "airflow": "airflow-reporting.json", "spark": "pandas-vs-spark.json",
             "postgres": "postgres-17.json", "sandbox": "bigquery-sandbox.json"}
    data = read_json(BENCH / names[name])
    if name == "airflow":
        return {"mode": data["mode"], "runs": [{k: run[k] for k in
                ("case", "state", "data_interval_start", "tasks")} for run in data["runs"]]}
    if name == "models":
        return {"experiments": [{k: row[k] for k in ("methods", "seed", "splits", "features", "limitations")}
                                for row in data["experiments"]]}
    if name == "spark":
        for run in data["runs"]:
            run["pyspark"].pop("plans", None)
    return data


def packet(store, day):
    from finsight.financial_report import csv_text
    batch = store.batch(day)
    paths = sorted((store.root / "publications" / str(day)).glob("*/report.json"),
                   key=lambda p: p.stat().st_mtime_ns, reverse=True)
    for path in paths[:20]:
        report = read_json(path)
        if report["batch_id"] != batch or report["business_date"] != str(day):
            continue
        identity = {k: v for k, v in report.items() if k != "created_utc"}
        digest = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
        if (path.parent.name != digest or report["controls"] != "PASSED"
                or report["human_review"] != "PENDING"):
            raise Missing
        current = store.summary(day)
        if any(current[k] != val for k, val in report["totals"].items() if k in current):
            raise Missing
        outcomes = {row["outcome"]: {k:row[k] for k in ("records","net_paise","absolute_paise")}
                    for row in store.reconciliation(day,aggregate=True)}
        quality = {row["dataset"]: {k:row[k] for k in ("accepted","rejected")}
                   for row in store.quality(day)}
        if report["outcomes"] != outcomes or report["quality"] != quality:
            raise Missing
        csv_file = path.with_name("report.csv")
        body = csv_text(report)
        if (not csv_file.is_file() or csv_file.stat().st_size > 2_000_000
                or csv_file.read_text(encoding="utf8") != body):
            raise Missing
        return report, body
    raise Missing


def scores(store, day, limit, offset, method, flagged):
    import pyarrow.parquet as pq
    folder = store.root / "experiments" / str(day) / "seed-42"
    metrics = read_json(folder / "metrics.json")
    if metrics["sources"][-1]["batch_id"] != store.batch(day):
        raise Missing
    path = folder / "scores.parquet"
    if not path.is_file() or path.stat().st_size > 100_000_000:
        raise Missing
    with path.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != metrics["scores_sha256"]:
            raise Missing
    output = []
    columns = ["business_date", "transaction_id", "rules_score", "rules_flag",
               "isolation_forest_score", "isolation_forest_flag"]
    with pq.ParquetFile(path) as reader:
        for block in reader.iter_batches(batch_size=4096, columns=columns):
            frame = block.to_pandas()
            frame = frame[frame.business_date == str(day)]
            if flagged:
                frame = frame[frame[method + "_flag"]]
            if offset >= len(frame):
                offset -= len(frame)
                continue
            output.extend(frame.iloc[offset:offset+limit+1-len(output)].to_dict("records"))
            offset = 0
            if len(output) > limit:
                break
    return output

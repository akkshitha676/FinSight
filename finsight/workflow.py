"""Idempotent daily workflow stages. No Airflow dependency or network calls on import."""
import csv
import hashlib
import json
import os
import sqlite3
import subprocess
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from .synthetic import FIELDS, generate_snapshot

STAGES = ("generate", "validate_schema", "process", "quality_gate", "load_warehouse",
          "reconcile", "report", "anomaly_detection", "educational_report", "audit")
SQL = Path(__file__).resolve().parents[1] / "sql" / "002_analytics.sql"


class InvalidBatch(ValueError):
    """A deterministic input or policy failure. Retrying unchanged data cannot help."""


def interval_day(start, end):
    if start is None or end is None or start.tzinfo is None or end.tzinfo is None:
        raise InvalidBatch("Expected a timezone-aware daily interval")
    start, end = start.astimezone(timezone.utc), end.astimezone(timezone.utc)
    if start.time() != datetime.min.time() or end - start != timedelta(days=1):
        raise InvalidBatch("Expected a full UTC calendar day")
    return start.date().isoformat()


def write_json(path, payload):
    from .etl import publication_workspace
    path.parent.mkdir(parents=True, exist_ok=True)
    with publication_workspace(path.parent) as tmp:
        file = tmp / "result.json"
        file.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf8")
        file.replace(path)


def generate(raw, day, count, behavioral=False):
    from .etl import fingerprint, publication_workspace
    raw.parent.mkdir(parents=True, exist_ok=True)
    if not raw.exists():
        with publication_workspace(raw.parent) as tmp:
            folder = tmp / "raw"
            generate_snapshot(folder, day, count, seed=42, behavioral=behavioral)
            info = dict(count=count, seed=42, batch_id=fingerprint(folder, day))
            if behavioral:
                info["labels_sha256"] = hashlib.sha256((folder / "behavior_labels.csv").read_bytes()).hexdigest()
            write_json(folder / "source.json", info)
            folder.rename(raw)
    info = source_info(raw, day, count)
    if behavioral != ("labels_sha256" in info):
        raise InvalidBatch("Use a fresh date or work directory for a different generator mode")
    return info


def source_info(raw, day, count):
    from .etl import fingerprint
    info = json.loads((raw / "source.json").read_text())
    expected = dict(count=count, seed=42, batch_id=fingerprint(raw, day))
    if "labels_sha256" in info:
        expected["labels_sha256"] = hashlib.sha256((raw / "behavior_labels.csv").read_bytes()).hexdigest()
    if info != expected:
        raise InvalidBatch("Source changed or conflicting transaction count")
    return info


def validate(raw, day, count):
    for name, fields in FIELDS.items():
        with (raw / f"{name}.csv").open(encoding="utf-8-sig", newline="") as file:
            reader = csv.reader(file, strict=True)
            if next(reader, None) != fields.split():
                raise InvalidBatch(f"Bad header for {name}")
            rows = 0
            for row in reader:
                if len(row) != len(fields.split()):
                    raise InvalidBatch(f"Malformed record in {name}")
                rows += 1
            if not rows:
                raise InvalidBatch(f"Empty {name}")
    return source_info(raw, day, count)


def process(root, day, engine):
    from .etl import manifest, prepare
    if engine == "pandas":
        prepare(root, day)
    elif engine == "pyspark":
        executable = os.environ.get("FINSIGHT_SPARK_PYTHON")
        if not executable or not Path(executable).is_absolute():
            raise InvalidBatch("Set FINSIGHT_SPARK_PYTHON to the isolated Spark interpreter")
        env = {k: os.environ[k] for k in ("HOME", "PATH", "LANG", "TMPDIR") if k in os.environ}
        env.update(SPARK_LOCAL_IP="127.0.0.1", PYTHONPATH=str(SQL.parents[1]),
                   PYSPARK_PYTHON=executable)
        subprocess.run([executable, "-m", "finsight.phase2", "prepare", "--engine", "pyspark",
                        "--root", str(root), "--date", day], env=env, check=True, timeout=1500)
    else:
        raise InvalidBatch("Unknown engine")
    if manifest(root / f"date={day}")["engine"] != engine:
        raise InvalidBatch("Snapshot already prepared by another engine")


def gate(folder, info, count, max_rate, min_settlements):
    import pyarrow.parquet as pq

    if not 0 <= max_rate <= 1 or not 0 <= min_settlements <= 1:
        raise InvalidBatch("Invalid quality limits")
    counts = info["counts"]
    for name in FIELDS:
        accepted, rejected = counts[name]["accepted"], counts[name]["rejected"]
        total = accepted + rejected
        if accepted < 1 or rejected / total > max_rate:
            raise InvalidBatch(f"{name} rejected={rejected} total={total} limit={max_rate}")
        for layer, expected in (("curated", accepted), ("quarantine", rejected), ("staging", total)):
            actual = sum(pq.read_metadata(p).num_rows for p in (folder / layer / name).glob("*.parquet"))
            if actual != expected:
                raise InvalidBatch(f"Incomplete {layer} for {name}")
    if counts["transactions"]["accepted"] != count:
        raise InvalidBatch("Transaction count mismatch")
    if counts["settlements"]["accepted"] < count * min_settlements:
        raise InvalidBatch("Insufficient settlement coverage")


def local_load(folder, info, target):
    """Publish a complete daily SQLite warehouse with an exclusive hard link."""
    import pandas as pd
    from .etl import publication_workspace

    target.parent.mkdir(parents=True, exist_ok=True)
    if not target.exists():
        with publication_workspace(target.parent) as tmp:
            db_path = tmp / "warehouse.sqlite"
            with closing(sqlite3.connect(db_path)) as db:
                for name, fields in FIELDS.items():
                    table = ("fact_" if "business_date" in fields else "dim_") + name
                    for part in sorted((folder / "curated" / name).glob("*.parquet")):
                        frame = pd.read_parquet(part)
                        if "business_date" not in frame:
                            frame.insert(0, "business_date", info["business_date"])
                        if not frame.business_date.eq(info["business_date"]).all():
                            raise InvalidBatch("Unexpected business date")
                        frame.to_sql(table, db, if_exists="append", index=False)
                    db.execute(f"CREATE UNIQUE INDEX key_{name} ON {table}({fields.split()[0]})")
                    if db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] != info["counts"][name]["accepted"]:
                        raise InvalidBatch(f"Load count mismatch for {name}")
                db.execute("CREATE TABLE batches(batch_id TEXT PRIMARY KEY)")
                db.execute("INSERT INTO batches VALUES (?)", (info["batch_id"],))
                db.commit()
            try:
                os.link(db_path, target)
                return "COMMITTED"
            except FileExistsError:
                pass
    with closing(sqlite3.connect(target.as_uri() + "?mode=ro", uri=True)) as db:
        if db.execute("SELECT batch_id FROM batches").fetchall() != [(info["batch_id"],)]:
            raise InvalidBatch("Conflicting warehouse day")
    return "SKIPPED"


def remote(target, folder, info, load):
    """Only the deployment environment can select an external destination."""
    day = info["business_date"]
    if target == "postgres":
        import psycopg
        from .warehouse import ingest
        dsn = os.environ["FINSIGHT_DSN"]
        if load:
            return ingest(dsn, folder)
        with psycopg.connect(dsn) as db:
            if db.execute("SELECT batch_id FROM batches WHERE business_date=%s", (day,)).fetchone() != (info["batch_id"],):
                raise InvalidBatch("PostgreSQL batch mismatch")
            return db.execute("SELECT outcome,count(*),sum(variance_paise),sum(abs(variance_paise)) "
                              "FROM reconciliation WHERE business_date=%s GROUP BY outcome", (day,)).fetchall()
    if target == "bigquery":
        from google.cloud import bigquery
        from . import bq
        from .google_sql import queries
        from .lake import publish
        cfg = bq.Settings.env()
        client = bigquery.Client(project=cfg.project, location=cfg.location)
        business_date = date.fromisoformat(day)
        if load:
            files = publish(folder, folder.parent / "lake")
            return bq.ingest(client, cfg, business_date, info["batch_id"], files, "sandbox")
        if ("batches", info["batch_id"], 1) not in bq.state(client, cfg, business_date):
            raise InvalidBatch("BigQuery batch mismatch")
        return bq.query(client, cfg, business_date, queries(cfg.project, cfg.dataset)["outcomes"])
    raise InvalidBatch("Unknown warehouse")


def reconcile(target, db_path, folder, info):
    if target == "local":
        # SQLite 3.39+ supports the same full outer join as the PostgreSQL view.
        body = SQL.read_text().split("VIEW reconciliation AS", 1)[1].split(";", 1)[0]
        with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)) as db:
            if db.execute("SELECT batch_id FROM batches").fetchone() != (info["batch_id"],):
                raise InvalidBatch("Local batch mismatch")
            # SQLite can otherwise scan the entire aggregate for every transaction.
            postings, paired = body.split("), paired AS (", 1)
            db.execute("CREATE TEMP TABLE postings AS " + postings.split("postings AS (", 1)[1])
            db.execute("CREATE UNIQUE INDEX posting_key ON postings(business_date,transaction_id)")
            rows = db.execute("SELECT outcome,count(*),sum(variance_paise),sum(abs(variance_paise)) "
                              f"FROM (WITH paired AS ({paired}) GROUP BY outcome").fetchall()
    else:
        rows = remote(target, folder, info, False)
    summary = {label: dict(records=int(n), net_paise=int(net), absolute_paise=int(absolute))
               for label, n, net, absolute in rows}
    if sum(v["records"] for k, v in summary.items() if k != "ORPHAN_SETTLEMENT") != info["counts"]["transactions"]["accepted"]:
        raise InvalidBatch("Reconciliation coverage mismatch")
    return summary


def execute(stage, root, day, params, target="local"):
    """Each stage reopens immutable artifacts. No financial rows pass through XCom."""
    from .etl import manifest
    root = Path(root).resolve()
    raw = root / "raw" / day
    folder = root / f"date={day}"
    count, engine = params["count"], params["engine"]
    if target not in ("local", "postgres", "bigquery") or stage not in STAGES:
        raise InvalidBatch("Invalid stage or target")
    if stage == "generate":
        if params.get("anomalies") and count < 1000:
            raise InvalidBatch("Anomaly evaluation needs at least 1,000 synthetic transactions")
        if params.get("educational") and target != "local":
            raise InvalidBatch("Educational reporting currently requires the local warehouse")
        return generate(raw, day, count, params.get("anomalies", False))
    if stage == "validate_schema":
        return validate(raw, day, count)
    if stage == "process":
        process(root, day, engine)
    info = manifest(folder)
    batch = info["batch_id"]
    if (info["business_date"] != day or info["engine"] != engine
            or batch != source_info(raw, day, count)["batch_id"]):
        raise InvalidBatch("Manifest conflict")
    result = dict(batch_id=batch)
    if stage == "anomaly_detection":
        if not params.get("anomalies"):
            return dict(result, enabled=False)
        from .anomaly import experiment
        metrics = experiment(root, day, count=count, test_days=1, existing=True)
        return dict(result, enabled=True, scores_sha256=metrics["scores_sha256"])
    if stage == "educational_report":
        if not params.get("educational"):
            return dict(result, enabled=False)
        if target != "local":
            raise InvalidBatch("Educational reporting requires local warehouse controls")
        from .financial_report import publish
        path = publish(root, day, include_scores=params.get("anomalies", False))
        return dict(result, enabled=True, publication_id=path.name)
    db_path = root / "warehouse" / f"{day}.sqlite"
    output = root / "results" / target / day
    if stage in ("quality_gate", "load_warehouse"):
        # Repeat checks on direct task clears and retries before any warehouse mutation.
        gate(folder, info, count, params["max_reject_rate"], params["min_settlement_ratio"])
        result["rejected"] = sum(v["rejected"] for v in info["counts"].values())
        if stage == "load_warehouse":
            result["load_status"] = (local_load(folder, info, db_path) if target == "local"
                                     else remote(target, folder, info, True))
    if stage == "reconcile":
        result["outcomes"] = reconcile(target, db_path, folder, info)
        write_json(output / "reconciliation.json", result)
    if stage in ("report", "audit"):
        previous = "reconciliation" if stage == "report" else "report"
        report = json.loads((output / f"{previous}.json").read_text())
        if report["batch_id"] != batch:
            raise InvalidBatch("Report batch mismatch")
        result["exceptions"] = sum(v["records"] for k, v in report["outcomes"].items()
                                   if k not in ("MATCHED", "NOT_APPLICABLE"))
        if stage == "report":
            report.update(result, business_date=day, counts=info["counts"], engine=engine, warehouse=target)
            write_json(output / "report.json", report)
    return result

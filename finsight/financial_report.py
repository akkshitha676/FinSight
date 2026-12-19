"""Publish read-only, controlled educational reports from a synthetic daily warehouse."""
import csv
import hashlib
import json
import re
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

import yaml

from .etl import manifest, publication_workspace
from .explanations import explain
from .workflow import InvalidBatch, gate, reconcile, source_info

RULES = Path(__file__).resolve().parents[1] / "config/financial_report.yaml"
NOTICE = "Educational simulation using synthetic data. Not an official RBI CIMS submission or certified regulatory compliance."


def require(condition, message):
    if not condition:
        raise InvalidBatch(message)


def read_rules(path):
    raw = path.read_bytes()
    rules = yaml.safe_load(raw)
    require(re.fullmatch(r"[0-9]+(?:\.[0-9]+)*", rules["report_version"]), "Invalid version")
    for section, field in (("transaction_summary", "high_value_paise"),
                           ("settlement_reconciliation", "absolute_variance_alert_paise"),
                           ("exception_reporting", "alert_count"), ("audit_controls", "minimum_accepted_transactions")):
        value = rules[section][field]
        require(type(value) is int and value > 0, "Expected positive integer threshold")
    require(0 <= rules["data_quality"]["max_rejection_rate"] <= 1, "Invalid rejection rate")
    controls = rules["audit_controls"]
    require(controls["require_human_review"] is True and controls["require_source_hash"] is True,
            "Mandatory controls cannot be disabled")
    return rules, hashlib.sha256(raw).hexdigest()


def warehouse_totals(db_path, info, high_value):
    with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        require(db.execute("SELECT batch_id FROM batches").fetchall() == [(info["batch_id"],)], "Wrong batch")
        tx = db.execute("""SELECT count(*), SUM(amount_paise), SUM(status='APPROVED'),
                        SUM(CASE WHEN status='APPROVED' THEN amount_paise ELSE 0 END),
                        SUM(amount_paise >= ?), MIN(business_date), MAX(business_date)
                        FROM fact_transactions""", (high_value,)).fetchone()
        st = db.execute("""SELECT count(*), SUM(amount_paise), MIN(business_date), MAX(business_date)
                        FROM fact_settlements""").fetchone()
        require(tx[-2:] == st[-2:] == (info["business_date"],)*2, "Mixed warehouse dates")
        return dict(transactions=tx[0], transaction_paise=tx[1], approvals=tx[2],
                    approved_paise=tx[3], high_value_count=tx[4], settlements=st[0], posted_paise=st[1])


def verify_totals(root, day, rules):
    """Compare warehouse aggregates to Parquet and the persisted reconciliation independently."""
    import pyarrow.parquet as pq
    folder = root / f"date={day}"
    info = manifest(folder)
    counts = info["counts"]
    n = counts["transactions"]["accepted"]
    require(n >= rules["audit_controls"]["minimum_accepted_transactions"], "Volume below minimum")
    require(info["business_date"] == day, "Wrong manifest date")
    require(source_info(root / "raw" / day, day, n)["batch_id"] == info["batch_id"], "Source mismatch")
    gate(folder, info, n, 1, 0)
    db_path = root / "warehouse" / f"{day}.sqlite"
    high = rules["transaction_summary"]["high_value_paise"]
    totals = warehouse_totals(db_path, info, high)
    for name, measure in (("transactions", "transaction_paise"), ("settlements", "posted_paise")):
        require(totals[name] == counts[name]["accepted"], f"{name} count mismatch")
        amount = approved = approvals = high_count = 0
        for part in sorted((folder / "curated" / name).glob("*.parquet")):
            data = pq.ParquetFile(part).read()
            values = data["amount_paise"].to_pylist()
            require(all(type(v) is int and v > 0 for v in values), "Expected integer paise")
            amount += sum(values)
            if name == "transactions":
                high_count += sum(v >= high for v in values)
                for value, status in zip(values, data["status"].to_pylist()):
                    if status == "APPROVED":
                        approved += value
                        approvals += 1
        require(amount == totals[measure], f"{name} monetary mismatch")
        if name == "transactions":
            require((approved, approvals, high_count) == (totals["approved_paise"], totals["approvals"],
                                                         totals["high_value_count"]), "Approval or size mismatch")

    report = json.loads((root / "results/local" / day / "report.json").read_text())
    outcomes = reconcile("local", db_path, folder, info)
    require(report["batch_id"] == info["batch_id"] and report["business_date"] == day
            and report["counts"] == counts and report["outcomes"] == outcomes, "Report mismatch")
    totals.update(net_paise=sum(v["net_paise"] for v in outcomes.values()),
                  absolute_paise=sum(v["absolute_paise"] for v in outcomes.values()),
                  exceptions=sum(v["records"] for k, v in outcomes.items() if k not in ("MATCHED", "NOT_APPLICABLE")),
                  rejected=sum(v["rejected"] for v in counts.values()))
    require(totals["posted_paise"] - totals["approved_paise"] == totals["net_paise"], "Unbalanced net variance")
    require(totals["exceptions"] == report["exceptions"], "Wrong exception count")
    return info, totals, outcomes


def score_summary(root, day, info):
    import pandas as pd
    folder = root / "experiments" / day / "seed-42"
    metrics = json.loads((folder / "metrics.json").read_text())
    last = metrics["sources"][-1]
    require(last["day"] == day and last["batch_id"] == info["batch_id"], "Stale anomaly scores")
    scores = folder / "scores.parquet"
    require(hashlib.sha256(scores.read_bytes()).hexdigest() == metrics["scores_sha256"], "Score hash mismatch")
    frame = pd.read_parquet(scores)
    today = frame[frame.business_date == day]
    ids = pd.read_parquet(root / f"date={day}" / "curated/transactions", columns=["transaction_id"])
    require(today.transaction_id.is_unique and set(today.transaction_id) == set(ids.transaction_id),
            "Score coverage mismatch")
    return dict(scores_sha256=metrics["scores_sha256"], rules_flagged=int(today.rules_flag.sum()),
                isolation_forest_flagged=int(today.isolation_forest_flag.sum()),
                interpretation="Synthetic review signals only. No fraud or compliance determination.")


def publish(root, day, rules_path=RULES, provider=None, include_scores=False):
    root = Path(root).resolve()
    rules, rule_hash = read_rules(Path(rules_path))
    info, totals, outcomes = verify_totals(root, day, rules)
    flags = dict(
        settlement_variance=totals["absolute_paise"] >= rules["settlement_reconciliation"]["absolute_variance_alert_paise"],
        exception_volume=totals["exceptions"] >= rules["exception_reporting"]["alert_count"],
        data_quality=any(c["rejected"] / (c["accepted"]+c["rejected"]) > rules["data_quality"]["max_rejection_rate"]
                         for c in info["counts"].values()))
    meta = dict(business_date=day, batch_id=info["batch_id"], report_version=rules["report_version"],
                rules_sha256=rule_hash, source=f"warehouse/{day}.sqlite", engine=info["engine"],
                currency="INR", unit="paise", controls="PASSED", human_review="PENDING", notice=NOTICE)
    signals = score_summary(root, day, info) if include_scores else None
    report = dict(**meta, created_utc=datetime.now(timezone.utc).isoformat(), totals=totals, flags=flags,
                  behavioral_review=signals,
                  quality=info["counts"], outcomes=outcomes, rules=rules,
                  explanation=explain(totals, provider))
    # Pair the JSON and CSV in a single atomic publication. Never replace prior versions.
    identity = {k: v for k, v in report.items() if k != "created_utc"}
    digest = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
    parent = root / "publications" / day
    parent.mkdir(parents=True, exist_ok=True)
    target = parent / digest
    if target.exists():
        prior = json.loads((target / "report.json").read_text())
        require({k: v for k, v in prior.items() if k != "created_utc"} == identity, "Published data changed")
        require((target / "report.csv").read_text() == csv_text(prior), "Published CSV changed")
        return target
    with publication_workspace(parent) as tmp:
        work = tmp / "report"
        work.mkdir()
        (work / "report.json").write_text(json.dumps(report, indent=2) + "\n")
        (work / "report.csv").write_text(csv_text(report))
        work.rename(target)
    return target


def csv_text(report):
    from io import StringIO
    row = {k: v for k, v in report.items() if isinstance(v, str)}
    row.update(report["totals"])
    if report["behavioral_review"]:
        row.update(report["behavioral_review"])
    row.update({f"alert_{k}": v for k, v in report["flags"].items()})
    row.update({f"rejected_{k}": v["rejected"] for k, v in report["quality"].items()})
    row.update({f"count_{k}": v["records"] for k, v in sorted(report["outcomes"].items())})
    buf = StringIO()
    writer = csv.DictWriter(buf, fieldnames=list(row), lineterminator="\n")
    writer.writeheader()
    writer.writerow(row)
    return buf.getvalue()

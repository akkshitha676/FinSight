"""Atomic immutable daily batch loading, rejection audit and SQL reconciliation."""
import csv
import hashlib
import json
import sqlite3
from datetime import date, datetime, timezone
from pathlib import Path
from .generate import TX_FIELDS, LEDGER_FIELDS

SCHEMA = Path(__file__).resolve().parents[1] / "sql" / "schema.sql"
MAX_PAISE = 10**12


def connect(db: Path):
    db.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db)
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA.read_text())
    return conn


def fingerprint(src: Path):
    h = hashlib.sha256()
    for filename in ("transactions.csv", "ledger.csv"):
        b = (src / filename).read_bytes()
        h.update(filename.encode() + b"\0" + len(b).to_bytes(8, "big") + b)
    return h.hexdigest()


def validate(row, fields, day, seen, key, source):
    if set(row) != set(fields) or any(not isinstance(row[k], str) or not row[k].strip() for k in fields):
        return "MISSING_OR_EXTRA_FIELD"
    if row["business_date"] != day:
        return "WRONG_BUSINESS_DATE"
    if row["currency"] != "INR":
        return "UNSUPPORTED_CURRENCY"
    try:
        amount = int(row["amount_paise"])
        if not 0 < amount <= MAX_PAISE:
            raise ValueError()
    except ValueError:
        return "INVALID_AMOUNT"
    if source == "transactions" and row["status"] not in ("APPROVED", "DECLINED"):
        return "INVALID_STATUS"
    if row[key] in seen:
        return "DUPLICATE_SOURCE_ID"
    seen.add(row[key])
    return None


def load(db: Path, src: Path, day: str):
    date.fromisoformat(day)
    digest = fingerprint(src)
    conn = connect(db)
    try:
        conn.execute("BEGIN IMMEDIATE")
        previous = conn.execute("SELECT input_sha256 FROM batches WHERE business_date=?", (day,)).fetchone()
        if previous:
            if previous[0] != digest:
                raise ValueError("Changed input for closed batch: use a distinct business date or an explicit correction process")
            conn.commit()
            return "SKIPPED_IDENTICAL_BATCH"
        counts = [0, 0]
        rejected = 0
        for idx, (source, fields, key) in enumerate([
                ("transactions", TX_FIELDS, "transaction_id"), ("ledger", LEDGER_FIELDS, "ledger_id")]):
            seen = set()
            with (src / f"{source}.csv").open(newline="", encoding="utf-8") as fh:
                reader = csv.DictReader(fh)
                if reader.fieldnames != fields:
                    raise ValueError(f"Invalid header in {source}")
                placeholders = ",".join("?" for _ in fields)
                sql = f"INSERT INTO {source} ({','.join(fields)}) VALUES ({placeholders})"
                for row_no, row in enumerate(reader, 2):
                    reason = validate(row, fields, day, seen, key, source)
                    if reason:
                        # DictReader uses a None key for extra cells; convert to str for JSON safety.
                        conn.execute("INSERT INTO quarantine VALUES (?,?,?,?,?)",
                                     (day, source, row_no, reason, json.dumps({str(k): v for k,v in row.items()})))
                        rejected += 1
                    else:
                        conn.execute(sql, [int(row[f]) if f == "amount_paise" else row[f] for f in fields])
                        counts[idx] += 1
        if fingerprint(src) != digest:
            raise ValueError("Input files changed during processing")
        conn.execute("INSERT INTO batches VALUES (?,?,?,?,?,?)",
                     (day, digest, datetime.now(timezone.utc).isoformat(), *counts, rejected))
        conn.commit()
        return "COMMITTED"
    except:
        conn.rollback()
        raise
    finally:
        conn.close()


def report(db: Path, day: str):
    conn = connect(db)
    try:
        batch = conn.execute("SELECT * FROM batches WHERE business_date=?", (day,)).fetchone()
        if not batch:
            raise ValueError("No committed batch for this date")
        outcomes = [dict(r) for r in conn.execute(
            """SELECT outcome, COUNT(*) AS records, SUM(expected_paise) AS expected_paise,
            SUM(ledger_paise) AS ledger_paise, SUM(variance_paise) AS net_variance_paise,
            SUM(ABS(variance_paise)) AS absolute_variance_paise
            FROM reconciliation WHERE business_date=? GROUP BY outcome ORDER BY outcome""", (day,))]
        exceptions = [dict(r) for r in conn.execute(
            "SELECT * FROM reconciliation WHERE business_date=? AND outcome NOT IN ('MATCHED','NOT_APPLICABLE') ORDER BY transaction_id", (day,))]
        quality = [dict(r) for r in conn.execute(
            "SELECT source, reason, COUNT(*) AS records FROM quarantine WHERE business_date=? GROUP BY source,reason ORDER BY source,reason", (day,))]
        return {"report_type": "SIMULATED_INTERNAL_RECONCILIATION", "currency": "INR",
                "monetary_unit": "paise", "batch": dict(batch), "outcomes": outcomes,
                "quality": quality, "exceptions": exceptions}
    finally:
        conn.close()

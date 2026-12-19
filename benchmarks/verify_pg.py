"""Independent expectations for FinSight's seeded full 1,000-row blocks."""
from collections import Counter
from datetime import date
from decimal import Decimal

import pandas as pd

DAY = "2026-12-18"
DATE = date.fromisoformat(DAY)
QUERIES = {
    "daily": "SELECT * FROM daily_summary",
    "merchant": "SELECT * FROM merchant_analytics",
    "rolling": "SELECT * FROM account_rolling",
    "quality": "SELECT * FROM quality_metrics",
    "outcomes": "SELECT outcome,count(*),sum(variance_paise),sum(abs(variance_paise)) "
                "FROM reconciliation GROUP BY outcome",
    "exceptions": "SELECT transaction_id,outcome,postings,expected_paise,posted_paise,variance_paise "
                  "FROM reconciliation_exceptions",
}


def check(condition, label):
    if not condition:
        raise ValueError("Verification failed for " + label)


def expected(folder, n, day=DATE):
    """Compute from curated transactions and generator rules, independent of warehouse SQL."""
    blocks = n // 1000
    tx = folder / "curated/transactions"
    volumes, approvals, accounts = Counter(), Counter(), Counter()
    exceptions = []
    for part in sorted(tx.glob("*.parquet")):
        frame = pd.read_parquet(part)
        good = frame[frame.status == "APPROVED"]
        groups = good.groupby("merchant_id").amount_paise
        volumes.update(groups.sum().to_dict())
        approvals.update(groups.size().to_dict())
        accounts.update(good.groupby("account_id").amount_paise.sum().to_dict())
        ids = frame.transaction_id.str.slice(1).astype("int64")
        for key, value in frame.loc[ids % 1000 < 5, ["transaction_id", "amount_paise"]].itertuples(index=False, name=None):
            index = int(key[1:])
            exceptions.append((
                (f"unknown{index}", "ORPHAN_SETTLEMENT", 1, 0, value, value),
                (key, "MISSING_SETTLEMENT", 0, value, 0, -value),
                (key, "AMOUNT_MISMATCH", 1, value, value+1, 1),
                (key, "DUPLICATE_POSTING", 2, value, 2*value, value),
                (key, "UNEXPECTED_SETTLEMENT", 1, 0, value, value),
            )[index % 1000])
    ranks = {v: i for i, v in enumerate(sorted(set(volumes.values()), reverse=True), 1)}
    categories = pd.read_parquet(folder / "curated/merchants").set_index("merchant_id").category
    outcomes = [("MATCHED", n - 5*blocks, 0, 0), ("NOT_APPLICABLE", blocks, 0, 0)]
    for outcome in sorted({row[1] for row in exceptions}):
        values = [row[-1] for row in exceptions if row[1] == outcome]
        outcomes.append((outcome, len(values), sum(values), sum(map(abs, values))))
    return {
        "daily": [(day, n, 2*blocks, sum(volumes.values()))],
        "merchant": [(day, key, categories[key], approvals[key], value, ranks[value])
                     for key, value in volumes.items()],
        "rolling": [(key, day, value, value) for key, value in accounts.items()],
        "exceptions": exceptions,
        "outcomes": outcomes,
        "quality": [(day, name, accepted, rejected, Decimal(rejected)/(accepted+rejected))
                    for name, accepted, rejected in [
                        ("customers", 1000, 0), ("accounts", 1000, 0), ("merchants", 100, 0),
                        ("transactions", n, 2*blocks), ("settlements", n, blocks)]],
    }


def verify(name, rows, reference):
    if name == "quality":
        for row in rows:
            check(abs(row[-1] - Decimal(row[3]) / (row[2]+row[3])) < Decimal("1e-16"), "rate")
        rows = [r[:-1] for r in rows]
        reference = [r[:-1] for r in reference]
    check(Counter(rows) == Counter(reference), name)


def verify_counts(db, n, batch, replay):
    expected_counts = dict(dim_date=1, batches=1, quality=5, dim_customers=1000,
                           dim_accounts=1000, dim_merchants=100, fact_transactions=n,
                           fact_settlements=n, ingestion_audit=1+int(replay))
    actual = {t: db.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in expected_counts}
    check(actual == expected_counts, "table counts")
    events = [(batch, "COMMITTED")]
    if replay:
        events.append((batch, "SKIPPED"))
    check(db.execute("SELECT batch_id,event FROM ingestion_audit ORDER BY attempt").fetchall()
          == events, "audit")
    check(db.execute("SELECT business_date,batch_id FROM batches").fetchall() == [(DATE, batch)], "batch")
    return actual

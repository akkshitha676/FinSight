"""Deterministic, entirely synthetic INR payment and ledger snapshots."""
import csv
import random
from pathlib import Path
from datetime import date

TX_FIELDS = ["transaction_id", "business_date", "account_id", "merchant_category", "amount_paise", "currency", "status"]
LEDGER_FIELDS = ["ledger_id", "transaction_id", "business_date", "amount_paise", "currency"]


def generate(out: Path, day: str, count: int = 10000, seed: int = 42):
    date.fromisoformat(day)
    if count < 1:
        raise ValueError("count must be positive")
    out.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    tx, ledger = [], []
    for i in range(count):
        tid = f"T{day.replace('-', '')}-{i:08d}"
        amount = rng.randint(100, 500000)
        approved = rng.random() < .95
        row = dict(transaction_id=tid, business_date=day,
                   account_id=f"A{rng.randrange(10000):05d}",
                   merchant_category=rng.choice(["GROCERY", "TRAVEL", "DINING", "RETAIL", "OTHER"]),
                   amount_paise=amount, currency="INR", status="APPROVED" if approved else "DECLINED")
        tx.append(row)
        if approved and i % 97 != 0:
            ledger.append(dict(ledger_id=f"L{tid}", transaction_id=tid, business_date=day,
                               amount_paise=amount + (100 if i % 71 == 0 else 0), currency="INR"))
    # Deliberately injected quality/reconciliation cases for reproducibility.
    tx.append(dict(tx[0]))
    tx.append(dict(tx[0], transaction_id="INVALID", amount_paise=-50))
    ledger.append(dict(ledger_id="ORPHAN", transaction_id="UNKNOWN", business_date=day, amount_paise=500, currency="INR"))
    if ledger and len(ledger) > 1:
        ledger.append(dict(ledger[0], ledger_id="DUPLICATE-REFERENCE"))
    for name, rows, fields in [("transactions.csv", tx, TX_FIELDS), ("ledger.csv", ledger, LEDGER_FIELDS)]:
        with (out / name).open("w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=fields)
            w.writeheader()
            w.writerows(rows)
    return out

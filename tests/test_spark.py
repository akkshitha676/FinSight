"""Local integration tests with real Spark, no external services."""
import importlib.util
import shutil
import sqlite3
import tempfile
import unittest
from pathlib import Path

import pandas as pd

from finsight.etl import manifest, prepare
from finsight.spark_etl import session
from finsight.synthetic import FIELDS, generate_snapshot

DAY = "2026-12-18"


def read(folder, layer, name):
    parts = sorted((folder / layer / name).glob("*.parquet"))
    if not parts:
        return pd.DataFrame()
    frame = pd.concat([pd.read_parquet(p) for p in parts], ignore_index=True)
    return frame.sort_values(list(frame)).reset_index(drop=True)


def reconcile(folder):
    # Exercise the existing full-join view with local SQLite >= 3.39.
    sql = (Path(__file__).resolve().parents[1] / "sql/002_analytics.sql").read_text()
    body = sql.split("VIEW reconciliation AS", 1)[1].split(";", 1)[0]
    db = sqlite3.connect(":memory:")
    try:
        for name in ("transactions", "settlements"):
            read(folder, "curated", name).to_sql("fact_" + name, db, index=False)
        return sorted(db.execute(body).fetchall())
    finally:
        db.close()


@unittest.skipUnless(importlib.util.find_spec("pyspark"), "Install requirements-spark.txt")
class SparkParity(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = session()
        cls.addClassCleanup(cls.spark.stop)

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.raw = self.root / "pandas/raw" / DAY
        generate_snapshot(self.raw, DAY, 1000)
        self.other = self.root / "spark"

    def test_contract_and_replay(self):
        with (self.raw / "transactions.csv").open("a") as out:
            for key, day, account, amount, status in [
                ("T0", DAY, "A0", "1", "APPROVED"),
                ("X", DAY, "unknown", "1", "APPROVED"),
                ("X", "18/12/2026", " A0 ", "9007199254740993", " approved "),
                ("X", DAY, "A0", "2", "APPROVED"),
                ("Y", "2026-02-30", "A0", "9", "APPROVED"),
                ("Z", DAY, "A0", "2.30", "APPROVED"),
                ("BAD!", DAY, "A0", "-1", "DECLINED"),
                ("U", DAY, "A0", "20", "CANCELLED"),
                ("V", DAY, "A0", "0", "DECLINED")]:
                out.write(f"{key},{day},{account},M0,{amount},{status}\n")
        with (self.raw / "accounts.csv").open("a") as out:
            out.write("A0,C1\nA9999,unknown\n")
        shutil.copytree(self.raw, self.other / "raw" / DAY)
        left = prepare(self.root / "pandas", DAY, chunk_size=400)
        right = prepare(self.other, DAY, engine="pyspark", spark=self.spark)
        for key in ("counts", "batch_id"):
            self.assertEqual(manifest(left)[key], manifest(right)[key])
        for name in FIELDS:
            for layer in ("staging", "curated", "quarantine"):
                with self.subTest(name=name, layer=layer):
                    pd.testing.assert_frame_equal(read(left, layer, name), read(right, layer, name),
                                                  check_dtype=False, check_exact=True)
        tx = read(right, "curated", "transactions")
        self.assertEqual(str(tx.amount_paise.dtype), "int64")
        self.assertEqual(tx[tx.transaction_id == "X"].amount_paise.item(), 9007199254740993)
        self.assertEqual(tx.amount_paise.sum(), read(left, "curated", "transactions").amount_paise.sum())
        self.assertEqual(reconcile(left), reconcile(right))
        self.assertEqual({r[-1] for r in reconcile(right)}, {
            "MATCHED", "NOT_APPLICABLE", "ORPHAN_SETTLEMENT", "UNEXPECTED_SETTLEMENT",
            "DUPLICATE_POSTING", "MISSING_SETTLEMENT", "AMOUNT_MISMATCH"})
        before = manifest(right)
        self.assertEqual(manifest(prepare(self.other, DAY, engine="pyspark")), before)
        self.assertEqual(manifest(prepare(self.other, DAY)), before)
        generate_snapshot(self.other / "raw" / DAY, DAY, 1001)
        with self.assertRaises(ValueError):
            prepare(self.other, DAY, engine="pyspark")
        self.assertEqual(manifest(right), before)

    def test_failed_schema_does_not_publish(self):
        (self.raw / "merchants.csv").write_text("bad,header\nM1,Food\n")
        with self.assertRaisesRegex(ValueError, "Invalid schema"):
            prepare(self.root / "pandas", DAY, engine="pyspark", spark=self.spark)
        self.assertEqual(list((self.root / "pandas").iterdir()), [self.raw.parent])

import csv
from contextlib import closing
import tempfile
import unittest
from pathlib import Path
from finsight.generate import generate, TX_FIELDS, LEDGER_FIELDS
from finsight.pipeline import load, report, connect

DAY = "2026-12-18"


class PipelineTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)
        self.src = self.base / "raw"
        self.db = self.base / "db.sqlite"
        generate(self.src, DAY, 1000)

    def tearDown(self):
        self.tmp.cleanup()

    def test_valid_and_invalid_data(self):
        self.assertEqual(load(self.db, self.src, DAY), "COMMITTED")
        r = report(self.db, DAY)
        self.assertEqual(r["batch"]["transaction_rows"], 1000)
        self.assertEqual(r["batch"]["rejected_rows"], 2)
        outcomes = {x["outcome"]: x["records"] for x in r["outcomes"]}
        for outcome in ["MATCHED", "NOT_APPLICABLE", "ORPHAN_LEDGER", "MISSING_SETTLEMENT", "DUPLICATE_POSTING", "AMOUNT_MISMATCH"]:
            self.assertGreater(outcomes[outcome], 0)
        self.assertEqual(sum(outcomes.values()), 1001)

    def test_idempotent_replay_and_conflict(self):
        load(self.db, self.src, DAY)
        before = report(self.db, DAY)
        self.assertEqual(load(self.db, self.src, DAY), "SKIPPED_IDENTICAL_BATCH")
        self.assertEqual(before, report(self.db, DAY))
        generate(self.src, DAY, 1001)
        with self.assertRaises(ValueError):
            load(self.db, self.src, DAY)
        self.assertEqual(before, report(self.db, DAY))

    def test_atomic_rollback(self):
        (self.src / "ledger.csv").write_text("bad,header\n1,2\n")
        with self.assertRaises(ValueError):
            load(self.db, self.src, DAY)
        with closing(connect(self.db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0], 0)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM quarantine").fetchone()[0], 0)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM batches").fetchone()[0], 0)

    def test_exact_money_and_declined_settlement(self):
        tx = [
            ["A", DAY, "acct", "RETAIL", 101, "INR", "APPROVED"],
            ["B", DAY, "acct", "RETAIL", 200, "INR", "DECLINED"],
        ]
        led = [["L1", "A", DAY, 100, "INR"], ["L2", "B", DAY, 200, "INR"]]
        for name, header, rows in [("transactions", TX_FIELDS, tx), ("ledger", LEDGER_FIELDS, led)]:
            with (self.src / f"{name}.csv").open("w", newline="") as f:
                w = csv.writer(f); w.writerow(header); w.writerows(rows)
        load(self.db, self.src, DAY)
        r = {x["transaction_id"]: x for x in report(self.db, DAY)["exceptions"]}
        self.assertEqual(r["A"]["variance_paise"], -1)
        self.assertEqual(r["B"]["outcome"], "UNEXPECTED_SETTLEMENT")
        self.assertEqual(r["B"]["variance_paise"], 200)

    def test_cross_date_isolated(self):
        load(self.db, self.src, DAY)
        before = report(self.db, DAY)
        generate(self.src, "2026-12-19", 100)
        load(self.db, self.src, "2026-12-19")
        self.assertEqual(report(self.db, DAY), before)
        self.assertEqual(report(self.db, "2026-12-19")["batch"]["transaction_rows"], 100)


if __name__ == "__main__":
    unittest.main()

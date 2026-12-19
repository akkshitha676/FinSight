import os
import tempfile
import unittest
import uuid
from pathlib import Path

import pandas as pd
import psycopg
from psycopg.conninfo import make_conninfo

from finsight.etl import fingerprint, manifest, prepare
from finsight.synthetic import generate_snapshot
from finsight.warehouse import ingest, migrate

DAY = "2026-12-18"
DSN = os.getenv("FINSIGHT_TEST_DSN")


class Snapshot(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.raw = self.root / "raw" / DAY
        generate_snapshot(self.raw, DAY, 20)


class ETLTests(Snapshot):
    def test_deterministic_replay_and_conflict(self):
        snapshot = prepare(self.root, DAY)
        before = manifest(snapshot)
        generate_snapshot(self.raw, DAY, 20)
        self.assertEqual(fingerprint(self.raw, DAY), before["batch_id"])
        self.assertEqual(manifest(prepare(self.root, DAY)), before)
        generate_snapshot(self.raw, DAY, 21)
        with self.assertRaises(ValueError):
            prepare(self.root, DAY)
        self.assertEqual(manifest(snapshot), before)

    def test_quarantine_and_partition(self):
        snapshot = prepare(self.root, DAY)
        counts = manifest(snapshot)["counts"]
        self.assertEqual(counts["transactions"], {"accepted": 20, "rejected": 2})
        self.assertEqual(counts["settlements"]["rejected"], 1)
        self.assertEqual(sum(c["rejected"] for c in counts.values()), 3)
        tx = pd.read_parquet(snapshot / "curated/transactions")
        self.assertTrue(tx.business_date.eq(DAY).all())
        self.assertTrue(tx.transaction_id.is_unique)
        self.assertEqual(str(tx.amount_paise.dtype), "int64")
        invalid = pd.read_parquet(snapshot / "quarantine/transactions")
        self.assertEqual(set(invalid.reason), {"missing", "duplicate"})

    def test_injected_reconciliation_cases(self):
        folder = prepare(self.root, DAY) / "curated"
        tx = pd.read_parquet(folder / "transactions").set_index("transaction_id")
        postings = pd.read_parquet(folder / "settlements").groupby("transaction_id").amount_paise
        totals = postings.sum()
        self.assertEqual(set(totals.index) - set(tx.index), {"unknown0"})
        self.assertEqual(set(tx.index) - set(totals.index), {"T1", "T5"})
        self.assertEqual(totals["T2"] - tx.at["T2", "amount_paise"], 1)
        self.assertEqual(postings.size()["T3"], 2)
        self.assertEqual(tx.at["T4", "status"], "DECLINED")
        self.assertGreater(totals["T4"], 0)

    def test_precision_and_validation(self):
        with (self.raw / "transactions.csv").open("a") as file:
            for key, day, account, value in [
                ("X", DAY, "A0", "9007199254740993"), ("T0", DAY, "A0", "1"),
                ("Y", DAY, "A9999", "1"), ("Z", "2026-02-30", "A0", "2"),
                ("F", DAY, "A0", "1.5"), ("N", DAY, "A0", "-2")]:
                file.write(f"{key},{day},{account},M1,{value},approved\n")
        folder = prepare(self.root, DAY, chunk_size=1000)
        good = pd.read_parquet(folder / "curated/transactions")
        self.assertEqual(good.loc[good.transaction_id.eq("X"), "amount_paise"].item(), 9007199254740993)
        self.assertEqual(manifest(folder)["counts"]["transactions"]["rejected"], 7)

    def test_duplicate_across_parts(self):
        generate_snapshot(self.raw, DAY, 1000)
        with (self.raw / "transactions.csv").open("a") as file:
            file.write(f"T0,{DAY},A0,M1,1,APPROVED\n")
        info = manifest(prepare(self.root, DAY, chunk_size=500))
        self.assertEqual(info["counts"]["transactions"]["accepted"], 1000)

    def test_schema_failure_leaves_no_snapshot(self):
        (self.raw / "settlements.csv").write_text("bad,header\n1,2\n")
        with self.assertRaises(ValueError):
            prepare(self.root, DAY)
        self.assertEqual(list(self.root.iterdir()), [self.root / "raw"])


@unittest.skipUnless(DSN, "Set FINSIGHT_TEST_DSN for live PostgreSQL tests")
class WarehouseTests(Snapshot):
    def setUp(self):
        super().setUp()
        schema = "test_" + uuid.uuid4().hex
        self.dsn = make_conninfo(DSN, options=f"-c search_path={schema}")
        self.db = psycopg.connect(self.dsn, autocommit=True)
        self.addCleanup(self.db.close)
        self.db.execute(f"CREATE SCHEMA {schema}")
        self.addCleanup(self.db.execute, f"DROP SCHEMA {schema} CASCADE")
        migrate(self.dsn)
        self.folder = prepare(self.root, DAY)

    def test_replay_and_analytics(self):
        self.assertEqual(ingest(self.dsn, self.folder), "COMMITTED")
        self.assertEqual(ingest(self.dsn, self.folder), "SKIPPED")
        self.assertEqual(self.db.execute("SELECT transactions FROM daily_summary").fetchone(), (20,))
        rows = dict(self.db.execute("SELECT outcome,variance_paise FROM reconciliation_exceptions"))
        self.assertEqual(rows["AMOUNT_MISMATCH"], 1)
        self.assertEqual(set(rows), {"AMOUNT_MISMATCH", "MISSING_SETTLEMENT", "DUPLICATE_POSTING",
                                    "ORPHAN_SETTLEMENT", "UNEXPECTED_SETTLEMENT"})
        self.assertEqual(self.db.execute("SELECT sum(rejected) FROM quality_metrics").fetchone(), (3,))

    def test_constraints(self):
        ingest(self.dsn, self.folder)
        for error, statement in [
            (psycopg.errors.CheckViolation, "UPDATE fact_transactions SET amount_paise=0"),
            (psycopg.errors.ForeignKeyViolation, "UPDATE fact_transactions SET account_id='unknown'"),
            (psycopg.errors.UniqueViolation, "INSERT INTO fact_transactions SELECT * FROM fact_transactions")]:
            with self.assertRaises(error):
                self.db.execute(statement)

    def test_late_failure_rolls_back(self):
        part = next((self.folder / "curated/settlements").glob("*.parquet"))
        frame = pd.read_parquet(part)
        frame.loc[0, "amount_paise"] = -1
        frame.to_parquet(part, index=False)
        with self.assertRaises(psycopg.errors.CheckViolation):
            ingest(self.dsn, self.folder)
        for table in ("batches", "fact_transactions", "dim_customers", "quality"):
            self.assertEqual(self.db.execute(f"SELECT count(*) FROM {table}").fetchone(), (0,))
        self.assertEqual(self.db.execute("SELECT event FROM ingestion_audit").fetchone(), ("FAILED",))

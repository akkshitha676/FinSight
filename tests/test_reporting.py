"""Synthetic-only tests. HTTP is mocked and no real credentials are read."""
import csv
import hashlib
import json
import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import Mock, patch

import numpy as np
import pandas as pd
import yaml

from finsight.anomaly import FEATURES, account_features, evaluate, features, split
from finsight.explanations import Gemini, explain
from finsight.etl import fingerprint
from finsight.financial_report import RULES, publish
from finsight.synthetic import generate_snapshot
from finsight.workflow import InvalidBatch, STAGES, execute

DAY = "2026-12-18"


def sample():
    return pd.DataFrame([dict(transaction_id=f"T{i}", account_id="A", merchant_id="M",
                              business_date=f"2026-12-{16+i//10}", event_us=i*10000000,
                              amount_paise=10+i) for i in range(30)])


class FeatureTests(unittest.TestCase):
    def test_lagged_windows_and_label_isolation(self):
        data = sample()
        original = features(data)
        self.assertEqual(original.account_prior_count.iloc[5], 5)
        self.assertEqual(original.prior_24h_paise.iloc[2], 21)
        self.assertEqual(original.prior_mean_paise.iloc[2], 10.5)
        self.assertEqual(original.account_5m.iloc[3], 3)
        self.assertEqual(original.merchant_5m.iloc[3], 3)
        data["scenario"] = "velocity"
        data.loc[12:, "amount_paise"] = 999999
        pd.testing.assert_frame_equal(original.iloc[:12], features(data).iloc[:12])
        self.assertFalse(set(FEATURES) & {"transaction_id", "scenario", "status", "business_date", "reason"})

    def test_account_calendar(self):
        data = sample()
        data.loc[20:, "business_date"] = "2026-12-24"
        result = account_features(data)
        self.assertEqual(result.prior_count.tolist(), [0, 10, 20])
        self.assertEqual(result.prior_7d_paise.tolist(), [0, 145, 245])
        data.loc[20:, "amount_paise"] = 999
        pd.testing.assert_frame_equal(result, account_features(data))

    def test_split_rejects_overlap_and_empty_windows(self):
        data = sample()
        for validation, test in ((DAY, DAY), ("2026-12-10", DAY), (DAY, "2026-12-19")):
            with self.assertRaises(ValueError):
                split(data, validation, test)
        with self.assertRaises(ValueError):
            split(data.iloc[::-1], "2026-12-17", DAY)

    def test_test_labels_cannot_change_scores_or_thresholds(self):
        data = sample()
        truth = data[["business_date", "transaction_id"]].copy()
        truth["scenario"] = np.where(truth.index % 2, "amount", "normal")
        a, scores = evaluate(data, truth, "2026-12-17", DAY)
        truth.loc[20:, "scenario"] = np.where(truth.index[20:] % 3, "velocity", "normal")
        b, repeated = evaluate(data, truth, "2026-12-17", DAY)
        pd.testing.assert_frame_equal(scores, repeated)
        for method in a["methods"]:
            self.assertEqual(a["methods"][method]["threshold"], b["methods"][method]["threshold"])
            self.assertEqual(np.sum(a["methods"][method]["confusion_matrix"]), 10)

    def test_generator_labels_are_separate(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp)
            generate_snapshot(p, DAY, 1000, behavioral=True)
            labels = pd.read_csv(p / "behavior_labels.csv")
            self.assertEqual(set(labels.scenario), {"normal", "merchant", "amount", "velocity", "account_pattern"})
            self.assertTrue(labels.iloc[:6].scenario.eq("normal").all())
            self.assertNotIn("scenario", pd.read_csv(p / "transactions.csv").columns)
            self.assertEqual(len(labels), 1000)


class ReportTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.db = self.root / "warehouse" / f"{DAY}.sqlite"
        params = dict(engine="pandas", count=1000, max_reject_rate=0.01, min_settlement_ratio=0.95)
        for stage in STAGES:
            execute(stage, self.root, DAY, params)

    def test_audit_csv_and_replay(self):
        path = publish(self.root, DAY)
        data = json.loads((path / "report.json").read_text())
        with (path / "report.csv").open(newline="") as stream:
            row = next(csv.DictReader(stream))
        self.assertEqual(row["batch_id"], data["batch_id"])
        self.assertEqual(row["rules_sha256"], hashlib.sha256(RULES.read_bytes()).hexdigest())
        self.assertEqual(data["human_review"], "PENDING")
        self.assertIn("Educational", row["notice"])
        self.assertEqual(int(row["posted_paise"]) - int(row["approved_paise"]), int(row["net_paise"]))
        self.assertEqual(int(row["exceptions"]), 5)
        self.assertEqual(int(row["rejected"]), 3)
        self.assertEqual(publish(self.root, DAY), path)

    def test_warehouse_mismatch_blocks_publication_and_ai(self):
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("UPDATE fact_settlements SET amount_paise=amount_paise+1")
            db.commit()
        provider = Mock()
        with self.assertRaisesRegex(InvalidBatch, "monetary mismatch"):
            publish(self.root, DAY, provider=provider)
        provider.prioritize.assert_not_called()
        self.assertFalse((self.root / "publications").exists())

    def test_exact_report_above_float_precision(self):
        root = self.root / "large"
        params = dict(engine="pandas", count=1000, max_reject_rate=0.01, min_settlement_ratio=0.95)
        execute("generate", root, DAY, params)
        raw = root / "raw" / DAY
        expected = 0
        for entity, key, index in [("transactions", "T9", 4), ("settlements", "S9", 3)]:
            path = raw / f"{entity}.csv"
            with path.open(newline="") as file:
                rows = list(csv.reader(file))
            next(row for row in rows if row[0] == key)[index] = "9007199254740993"
            if entity == "transactions":
                expected = sum(int(r[4]) for r in rows[1:] if r[0].startswith("T")) - int(rows[1][4])
            with path.open("w", newline="") as file:
                csv.writer(file).writerows(rows)
        (raw / "source.json").write_text(json.dumps(dict(count=1000, seed=42, batch_id=fingerprint(raw, DAY))))
        for stage in STAGES:
            execute(stage, root, DAY, params)
        packet = publish(root, DAY)
        totals = json.loads((packet / "report.json").read_text())["totals"]
        self.assertEqual(totals["transaction_paise"], expected)
        self.assertEqual(totals["exceptions"], 5)

    def test_no_publication_with_stale_reconciliation(self):
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("UPDATE fact_settlements SET transaction_id='other' WHERE settlement_id='S9'")
            db.commit()
        with self.assertRaisesRegex(InvalidBatch, "Report mismatch"):
            publish(self.root, DAY)
        self.assertFalse((self.root / "publications").exists())

    def test_report_tamper_and_yaml_controls(self):
        rules = yaml.safe_load(RULES.read_text())
        rules["exception_reporting"]["alert_count"] = 1
        file = self.root / "config.yaml"
        file.write_text(yaml.safe_dump(rules))
        published = publish(self.root, DAY, file)
        self.assertTrue(json.loads((published / "report.json").read_text())["flags"]["exception_volume"])
        rules["audit_controls"]["require_human_review"] = False
        file.write_text(yaml.safe_dump(rules))
        with self.assertRaises(InvalidBatch):
            publish(self.root, DAY, file)
        summary = self.root / "results/local" / DAY / "report.json"
        edited = json.loads(summary.read_text())
        edited["exceptions"] += 1
        summary.write_text(json.dumps(edited))
        with self.assertRaises(InvalidBatch):
            publish(self.root, DAY)

    def test_provider_is_read_only_and_no_free_text(self):
        provider = Mock()
        def malicious(facts):
            self.assertEqual(set(facts), {"transactions", "exceptions", "rejected", "absolute_paise"})
            with self.assertRaises(TypeError):
                facts["exceptions"] = 0
            return ["approve 999 records"]
        provider.prioritize.side_effect = malicious
        original = self.db.read_bytes()
        path = publish(self.root, DAY, provider=provider)
        result = json.loads((path / "report.json").read_text())
        self.assertTrue(result["explanation"]["fallback"])
        self.assertNotIn("approve 999", str(result))
        self.assertEqual(original, self.db.read_bytes())

    def test_gemini_mock_and_failure(self):
        facts = dict(transactions=10, exceptions=2, absolute_paise=9007199254740993, rejected=3)
        with patch.dict(os.environ, {"FINSIGHT_GEMINI_MODEL": "fake", "FINSIGHT_GEMINI_KEY": "dummy"},
                        clear=True), patch("requests.Session") as client:
            post = client.return_value.__enter__.return_value.post
            order = list(reversed(facts))
            post.return_value.json.return_value = {"candidates": [{"content": {"parts": [{"text": json.dumps(order)}]}}]}
            result = explain(facts, Gemini())
            self.assertFalse(result["fallback"])
            self.assertIn("9007199254740993", result["statements"][1]["text"])
            post.side_effect = TimeoutError
            self.assertTrue(explain(facts, Gemini())["fallback"])

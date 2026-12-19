"""Local task and DAG contract tests. No external warehouse access."""
import importlib.util
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from finsight.workflow import InvalidBatch, STAGES, execute, interval_day

DAY = "2026-12-14"
PARAMS = dict(engine="pandas", count=1000, max_reject_rate=0.01, min_settlement_ratio=0.95)


class WorkflowTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)

    def run_to(self, stage):
        for name in STAGES:
            result = execute(name, self.root, DAY, PARAMS)
            if name == stage:
                return result

    def test_quality_prevents_direct_load(self):
        self.run_to("process")
        for stage in ("quality_gate", "load_warehouse"):
            with self.assertRaises(InvalidBatch):
                execute(stage, self.root, DAY, dict(PARAMS, max_reject_rate=0))
        self.assertFalse((self.root / "warehouse").exists())

    def test_partial_run_recovery_and_replay(self):
        self.assertEqual(self.run_to("load_warehouse")["load_status"], "COMMITTED")
        self.assertEqual(self.run_to("load_warehouse")["load_status"], "SKIPPED")
        self.assertEqual(self.run_to("audit")["exceptions"], 5)
        with self.assertRaises(InvalidBatch):
            execute("generate", self.root, DAY, dict(PARAMS, count=2000))

    def test_schema_and_digest_guards(self):
        self.run_to("generate")
        (self.root / "raw" / DAY / "accounts.csv").write_text("broken\n")
        with self.assertRaisesRegex(InvalidBatch, "header"):
            execute("validate_schema", self.root, DAY, PARAMS)
        with self.assertRaisesRegex(InvalidBatch, "Source changed"):
            execute("generate", self.root, DAY, PARAMS)

    def test_missing_file_blocks_even_remote_load(self):
        self.run_to("quality_gate")
        with patch("finsight.workflow.remote") as remote:
            with patch("pyarrow.parquet.read_metadata") as meta:
                meta.return_value.num_rows = 0
                with self.assertRaisesRegex(InvalidBatch, "Incomplete"):
                    execute("load_warehouse", self.root, DAY, PARAMS, "bigquery")
            remote.assert_not_called()

    def test_intervals(self):
        start = datetime(2024, 2, 29, tzinfo=timezone.utc)
        self.assertEqual(interval_day(start, start + timedelta(days=1)), "2024-02-29")
        for end in (None, start, start + timedelta(hours=23)):
            with self.assertRaises(InvalidBatch):
                interval_day(start, end)

    def test_spark_parameter(self):
        with patch.dict("os.environ", {"FINSIGHT_SPARK_PYTHON": ""}):
            with self.assertRaisesRegex(InvalidBatch, "FINSIGHT_SPARK_PYTHON"):
                execute("process", self.root, DAY, dict(PARAMS, engine="pyspark"))


@unittest.skipUnless(importlib.util.find_spec("airflow"), "Use the isolated Airflow environment")
class DagTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from dags.finsight_daily import dag
        cls.dag = dag

    def test_graph_and_retries(self):
        self.dag.validate()
        self.assertEqual(set(self.dag.task_ids), set(STAGES))
        for i, name in enumerate(STAGES):
            op = self.dag.get_task(name)
            self.assertEqual(op.upstream_task_ids, {STAGES[i-1]} if i else set())
            self.assertEqual(op.retries, 2)
            self.assertEqual(op.execution_timeout, timedelta(minutes=30))
            self.assertEqual(op.trigger_rule, "all_success")
            self.assertTrue(op.on_failure_callback)

    def test_params(self):
        from airflow.sdk.exceptions import ParamValidationError
        self.assertEqual(self.dag.params["engine"], "pandas")
        for name, value in (("count", 0), ("count", 1000001), ("engine", "shell"),
                            ("max_reject_rate", -0.1), ("min_settlement_ratio", 1.1)):
            with self.assertRaises(ParamValidationError):
                self.dag.params.get_param(name).resolve(value)

    def test_daily_backfill_dates(self):
        import pendulum
        from airflow.timetables.base import TimeRestriction
        self.assertFalse(self.dag.catchup)
        self.assertEqual(self.dag.max_active_runs, 1)
        start = pendulum.datetime(2026, 2, 28, tz="UTC")
        restriction = TimeRestriction(earliest=start, latest=start.add(days=1), catchup=True)
        first = self.dag.timetable.next_dagrun_info(last_automated_data_interval=None, restriction=restriction)
        second = self.dag.timetable.next_dagrun_info(last_automated_data_interval=first.data_interval,
                                                     restriction=restriction)
        self.assertEqual(interval_day(*first.data_interval), "2026-02-28")
        self.assertEqual(interval_day(*second.data_interval), "2026-03-01")
        manual = self.dag.timetable.infer_manual_data_interval(run_after=start.add(days=1, hours=9))
        self.assertEqual(manual, first.data_interval)

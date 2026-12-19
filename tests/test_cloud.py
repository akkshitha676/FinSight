"""Offline tests. Google client objects are mocks and never use ADC."""
import os
import subprocess
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import Mock, patch

import pyarrow as pa
import pyarrow.parquet as pq
from google.api_core.exceptions import Conflict, NotFound, PreconditionFailed

from finsight import bq
from finsight.cloud import verify_demo
from finsight.etl import manifest, prepare, publication_workspace
from finsight.google_sql import queries
from finsight.lake import COLUMNS, GCS, Local, digest, publish, schema
from finsight.synthetic import generate_snapshot

DAY = date(2026, 12, 18)
CFG = bq.Settings("sample-project", "finance", "US", 268435456, "sample-bucket")
BATCH = "a"*64


@unittest.skipUnless(os.name == "nt", "Windows ACL inheritance")
class WindowsPublicationTests(unittest.TestCase):
    def powershell(self, path, script):
        # A Python child of pwsh can pass PowerShell 7 module paths to Windows
        # PowerShell. Use the inbox .NET Framework host and no module autoloading.
        host = Path(os.environ["SystemRoot"]) / "System32/WindowsPowerShell/v1.0/powershell.exe"
        result = subprocess.run(
            [str(host), "-NoProfile", "-NonInteractive", "-Command",
             "$ErrorActionPreference = 'Stop'\n"
             "$PSModuleAutoLoadingPreference = 'None'\n"
             "$sid = [Security.Principal.WindowsIdentity]::GetCurrent().User\n" + script],
            env=dict(os.environ, FIN_TEST_PATH=str(path)), capture_output=True,
            text=True, errors="replace", timeout=30, check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr or result.stdout)
        return result.stdout.strip()

    def test_windows_publication_inherits_access(self):
        # A temporary directory can have a protected DACL with no ACEs marked
        # inherited on children. Establish a known policy on a new, empty child
        # before creating any outputs. Never modify TEMP or a published file.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve() / "destination"
            root.mkdir()
            self.powershell(root, """
                $acl = [Security.AccessControl.DirectorySecurity]::new()
                $acl.SetAccessRuleProtection($true, $false)
                $rule = [Security.AccessControl.FileSystemAccessRule]::new(
                    $sid, 'FullControl', 'ContainerInherit, ObjectInherit', 'None', 'Allow')
                $acl.AddAccessRule($rule)
                [IO.Directory]::SetAccessControl($env:FIN_TEST_PATH, $acl)
            """)
            generate_snapshot(root / "raw" / str(DAY), str(DAY), 1000)
            folder = prepare(root, str(DAY), chunk_size=600)
            files = publish(folder, root / "lake")
            with publication_workspace(root) as work:
                for path in (work, folder, folder / "manifest.json", files["fact_transactions"][0]):
                    with self.subTest(path=path.relative_to(root)):
                        state = self.powershell(path, """
                            $path = $env:FIN_TEST_PATH
                            $acl = if ([IO.Directory]::Exists($path)) {
                                [IO.Directory]::GetAccessControl($path, 'Access')
                            } else {
                                [IO.File]::GetAccessControl($path, 'Access')
                            }
                            $rules = $acl.GetAccessRules($false, $true, [Security.Principal.SecurityIdentifier])
                            $expected = @(foreach ($rule in $rules) {
                                if ($rule.IdentityReference -eq $sid -and $rule.AccessControlType -eq 'Allow' -and
                                    $rule.FileSystemRights -eq 'FullControl') { $rule }
                            })
                            "protected=$($acl.AreAccessRulesProtected) inheritedUserRules=$($expected.Count)"
                        """)
                        self.assertEqual(state, "protected=False inheritedUserRules=1")
            self.assertFalse(work.exists())


class LocalTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        generate_snapshot(self.base / "raw" / str(DAY), str(DAY), 1000)
        self.folder = prepare(self.base, str(DAY), chunk_size=600)

    def test_parquet_layers_and_replay(self):
        cache = self.base / "lake"
        files = publish(self.folder, cache)
        self.assertEqual(files, publish(self.folder, cache))
        for name, (path, count) in files.items():
            table = pq.ParquetFile(path).read()
            self.assertEqual(table.schema, schema(name))
            self.assertEqual(len(table), count)
            self.assertEqual(set(table["business_date"].to_pylist()), {DAY})
        self.assertEqual(schema("fact_transactions").field("amount_paise").type, pa.int64())
        prefix = files["batches"][0].parents[1]
        self.assertEqual({d.name for d in prefix.iterdir()}, {"raw", "staging", "curated", "quarantine"})
        self.assertEqual(sum(pq.read_metadata(p).num_rows for p in
                             (prefix / "quarantine").rglob("*.parquet")), 3)

    def test_immutable_local(self):
        file = self.folder / "manifest.json"
        store = Local(self.base / "cache")
        store.put("manifest", file)
        with self.assertRaises(ValueError):
            store.put("manifest", self.base / "raw" / str(DAY) / "customers.csv")

    def test_missing_curated_part(self):
        with (patch("finsight.lake.curated", return_value=[]),
              self.assertRaisesRegex(ValueError, "Incomplete")):
            publish(self.folder, self.base / "lake")

    def test_gcs_create_and_conflict(self):
        bucket = Mock()
        bucket.name = CFG.bucket
        blob = bucket.blob.return_value
        file = self.folder / "manifest.json"
        remote = GCS(bucket)
        self.assertEqual(remote.put("test", file), "gs://sample-bucket/test")
        self.assertEqual(blob.upload_from_filename.call_args.kwargs["if_generation_match"], 0)
        blob.upload_from_filename.side_effect = PreconditionFailed("exists")
        remote.put("test", file)
        self.assertEqual(blob.metadata["sha256"], digest(file))
        blob.reload.side_effect = lambda: setattr(blob, "metadata", {})
        with self.assertRaises(ValueError):
            remote.put("test", file)

    def test_mocked_acceptance_detects_mismatch(self):
        from benchmarks.verify_pg import expected
        info = manifest(self.folder)
        files = publish(self.folder, self.base / "lake")
        rows = [(k, info["batch_id"], n) for k, (_, n) in files.items()]
        ref = expected(self.folder, 1000)
        ref["counts"] = [(k, n) for k, _, n in rows if k not in ("batches", "batch_claims")]
        sql = queries(CFG.project, CFG.dataset)
        with patch.object(bq, "state", return_value=rows), patch.object(bq, "query") as run:
            run.side_effect = lambda *args: ref[next(k for k, v in sql.items() if v == args[3])]
            verify_demo(Mock(), CFG, DAY, self.folder)
            ref["exceptions"] = []
            with self.assertRaisesRegex(ValueError, "exceptions"):
                verify_demo(Mock(), CFG, DAY, self.folder)


class CloudTests(unittest.TestCase):
    def test_ddl_and_locations(self):
        client = Mock()
        client.get_dataset.return_value.location = "US"
        client.create_table.side_effect = lambda table, **kw: table
        bq.setup(client, CFG)
        self.assertEqual(client.create_table.call_count, 9)
        for name in COLUMNS:
            t = bq.definition(CFG, name)
            self.assertEqual(t.time_partitioning.field, "business_date")
            self.assertTrue(t.require_partition_filter)
            self.assertEqual([f.name for f in t.schema], schema(name).names)
        self.assertIn("transaction_id", bq.definition(CFG, "fact_settlements").clustering_fields)
        client.get_dataset.return_value.location = "EU"
        with self.assertRaises(ValueError):
            bq.setup(client, CFG)

    def test_sql(self):
        sql = queries(CFG.project, CFG.dataset)
        self.assertIn("FULL OUTER JOIN", sql["exceptions"])
        self.assertIn("RANGE BETWEEN 6 PRECEDING", sql["rolling"])
        self.assertIn("DENSE_RANK", sql["merchant"])
        for text in sql.values():
            self.assertIn("@day", text)
            self.assertIn(".batches`", text)
            self.assertNotRegex(text.upper(), r"\b(DELETE|INSERT|MERGE|UPDATE)\b")
        with self.assertRaises(ValueError):
            queries(CFG.project, "bad` name")

    def test_cost_guard(self):
        client = Mock()
        client.query.return_value.total_bytes_processed = 5
        self.assertEqual(bq.query(client, CFG, DAY, "SELECT @day", True), 5)
        self.assertTrue(client.query.call_args.kwargs["job_config"].dry_run)
        client.query.return_value.result.return_value = [(1,)]
        bq.query(client, CFG, DAY, "SELECT @day")
        self.assertEqual(client.query.call_args.kwargs["job_config"].maximum_bytes_billed, CFG.limit)
        client.query.return_value.total_bytes_processed = CFG.limit + 1
        with self.assertRaises(ValueError):
            bq.query(client, CFG, DAY, "SELECT @day")
        self.assertEqual(client.query.call_count, 4)

    def test_load_jobs(self):
        client = Mock()
        client.get_job.side_effect = NotFound("absent")
        target = CFG.ns + ".quality$20261218"
        job = Mock(destination=target, output_rows=5)
        client.load_table_from_file.return_value = job
        client.load_table_from_uri.return_value = job
        for _ in range(2):
            bq.load_part(client, CFG, DAY, BATCH, "quality", Path(__file__), 5, "sandbox")
        first, second = client.load_table_from_file.call_args_list
        self.assertEqual(first.kwargs["job_id"], second.kwargs["job_id"])
        self.assertEqual(first.args[1], target)
        config = first.kwargs["job_config"]
        self.assertEqual(config.write_disposition, "WRITE_EMPTY")
        self.assertEqual(config.source_format, "PARQUET")
        self.assertEqual(config.create_disposition, "CREATE_NEVER")
        client.load_table_from_uri.assert_not_called()
        bq.load_part(client, CFG, DAY, BATCH, "quality", "gs://sample-bucket/q", 5, "full")
        self.assertNotEqual(client.load_table_from_uri.call_args.kwargs["job_id"], first.kwargs["job_id"])
        client.get_job.side_effect = [NotFound("race"), job]
        client.load_table_from_uri.side_effect = Conflict("collision")
        bq.load_part(client, CFG, DAY, BATCH, "quality", "gs://sample-bucket/q", 5, "full")

    @patch.object(bq, "state")
    @patch.object(bq, "load_part")
    def test_resume_replay_and_conflict(self, load, state):
        files = {k: (Path("local"), 1) for k in COLUMNS}
        present = {}

        def add(client, cfg, day, batch, name, *args):
            present[name] = batch

        load.side_effect = add
        state.side_effect = lambda *args: [(k, v, 1) for k, v in present.items()]
        args = (Mock(), CFG, DAY, BATCH, files, "sandbox")
        self.assertEqual(bq.ingest(*args), "COMMITTED")
        self.assertEqual(next(iter(present)), "batch_claims")
        self.assertEqual(list(present)[-1], "batches")
        load.reset_mock()
        self.assertEqual(bq.ingest(*args), "SKIPPED")
        load.assert_not_called()
        del present["batches"]
        self.assertEqual(bq.ingest(*args), "COMMITTED")
        self.assertEqual(load.call_count, 1)
        present["quality"] = "b"*64
        with self.assertRaises(ValueError):
            bq.ingest(*args)

    def test_failure_stops_publication(self):
        files = {k: (Path("local"), 1) for k in COLUMNS}
        with patch.object(bq, "state", return_value=[("batch_claims", BATCH, 1)]), \
                patch.object(bq, "load_part", side_effect=TimeoutError) as load:
            with self.assertRaises(TimeoutError):
                bq.ingest(Mock(), CFG, DAY, BATCH, files, "sandbox")
            self.assertEqual(load.call_count, 1)
            self.assertNotEqual(load.call_args.args[4], "batches")

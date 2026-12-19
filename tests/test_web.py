"""Synthetic, isolated HTTP contract and access policy checks."""
import importlib.util
import secrets
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

AVAILABLE = all(importlib.util.find_spec(n) for n in ("fastapi","httpx","uvicorn"))
if AVAILABLE:
    from fastapi.testclient import TestClient
    from finsight.web.api import create_app
    from finsight.web.demo import STAGES, END, ROLES, execute, publish
    from finsight.web.store import Store


@unittest.skipUnless(AVAILABLE,"Use requirements-web.txt")
class WebTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        folder = tempfile.TemporaryDirectory()
        cls.addClassCleanup(folder.cleanup)
        root = Path(folder.name)
        cls.store = Store(root,"sqlite")
        cls.keys = {r:secrets.token_urlsafe(32) for r in ROLES}
        cls.app = create_app(cls.store, cls.keys)
        for stage in STAGES:
            if stage=="anomaly_detection":
                break
            execute(stage,root,str(END),dict(count=1000,engine="pandas",max_reject_rate=.01,min_settlement_ratio=.95))
        publish(root,str(END),include_scores=False)

    def setUp(self):
        self.client = self.enterContext(TestClient(self.app))

    def get(self,path,role="analyst",**params):
        return self.client.get("/"+path,params=dict(day=str(END),**params),
                               headers={"Authorization":"Bearer "+self.keys[role]})

    def test_roles(self):
        self.assertEqual(self.client.get("/health").status_code,200)
        self.assertEqual(self.client.get("/dates").status_code,401)
        self.assertEqual(self.client.post("/summary").status_code,405)
        for path in ("transactions","exceptions","accounts/rolling","anomalies","reports","reports/download"):
            self.assertEqual(self.get(path,"viewer",format="csv").status_code,403)
        self.assertEqual(self.get("audit").status_code,403)
        self.assertIn("/reports/download", self.client.get("/openapi.json").json()["paths"])

    def test_audit(self):
        res=self.get("transactions",q="NEVERLOG")
        events=self.get("audit","administrator")
        self.assertEqual(events.json()["items"][0]["request_id"],res.headers["X-Request-ID"])
        for secret in [*self.keys.values(),"NEVERLOG"]:
            self.assertNotIn(secret,events.text)

    def test_integers(self):
        with patch.object(self.store,"summary",return_value=dict(self.store.summary(END),net_paise=2**53+1)):
            self.assertEqual(self.get("summary").json()["net_paise"],2**53+1)

    def test_filters(self):
        result=self.get("transactions",limit=1,status="APPROVED").json()
        self.assertTrue(result["has_more"])
        row=result["items"][0]
        self.assertRegex(row["account_id"],"^AC-[A-F0-9]{10}$")
        self.assertNotIn("customer_id",row)
        self.assertIs(type(row["amount_paise"]),int)
        self.assertEqual(self.get("transactions",q=row["transaction_id"],merchant=row["merchant_id"],
                                  min_paise=row["amount_paise"]).json()["items"][0],row)
        self.assertNotEqual(row,self.get("transactions",limit=1,offset=1,status="APPROVED").json()["items"][0])

    def test_validation(self):
        for args in (dict(limit=101),dict(offset=-1),dict(q="' OR 1=1"),dict(min_paise=-1)):
            self.assertEqual(self.get("transactions",**args).status_code,422)
        self.assertEqual(self.get("anomalies").status_code,404)

    def test_warehouse(self):
        summary=self.get("summary","viewer").json()
        self.assertEqual(summary["transactions"],1000)
        self.assertEqual(summary["net_paise"],sum(r["variance_paise"] for r in self.get("exceptions").json()["items"]))
        for path in ("dates","quality","merchants","trend","accounts/rolling","batches","benchmarks/models"):
            self.assertEqual(self.get(path).status_code,200)
        with self.store.connect(END) as db, self.assertRaises(sqlite3.OperationalError):
            db.execute("CREATE TABLE forbidden (id int)")

    def test_report_control(self):
        self.assertEqual(self.get("reports/download",format="json").json(),self.get("reports").json())
        with patch.object(self.store,"summary",return_value=dict(self.store.summary(END),transactions=999)):
            self.assertEqual(self.get("reports").status_code,404)

    def test_changed_csv_blocks_both_exports(self):
        path = next((self.store.root/"publications"/str(END)).glob("*/report.csv"))
        self.addCleanup(path.write_bytes, path.read_bytes())
        path.write_bytes(b"changed")
        for fmt in ("csv", "json"):
            self.assertEqual(self.get("reports/download", format=fmt).status_code,404)

    def test_errors(self):
        with patch.object(self.store,"dates",side_effect=RuntimeError("private details")):
            res=self.get("dates")
        self.assertEqual(res.status_code,503)
        self.assertNotIn("private details",res.text)
        self.assertEqual(res.headers["X-Request-ID"],res.json()["request_id"])

    def test_postgres_read_only_contract(self):
        store=Store(self.store.root,"postgres")
        with patch.dict("os.environ",FINSIGHT_WEB_DSN="unused"), patch("psycopg.connect") as connect:
            db=connect.return_value.__enter__.return_value
            store.transactions(END,10,0,"T205",None,"",0)
            calls=db.execute.call_args_list
            self.assertEqual(calls[0].args[0],"SET TRANSACTION READ ONLY")
            sql,params=calls[-1].args
            self.assertIn("%(search)s",sql)
            self.assertNotIn("t205",sql)
            self.assertEqual(params["search"],"%t205%")

    def test_bigquery_batch_scope(self):
        store=Store(self.store.root,"bigquery")
        with patch.object(store,"bigquery",return_value=[]) as query:
            store.rolling(END,10,0)
            sql,params=query.call_args.args
            self.assertIn("USING(business_date,batch_id)",sql)
            self.assertEqual(params["since"],"2026-12-12")
            self.assertEqual(params["day"],str(END))

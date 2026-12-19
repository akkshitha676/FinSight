"""Bounded read operations over the daily SQLite, PostgreSQL and BigQuery schemas."""
import json
import os
import re
import sqlite3
from contextlib import closing, contextmanager
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from time import monotonic

from .demo import ROOT


class Missing(Exception):
    pass


def clean(row):
    out = {}
    for k, v in row.items():
        if isinstance(v, Decimal):
            if v != v.to_integral_value():
                raise ValueError("Non-integer result")
            v = int(v)
        if k.endswith("_paise") and v is not None and type(v) is not int:
            raise ValueError("Unexpected monetary representation")
        out[k] = v.isoformat() if isinstance(v, date) else v
    return out


def read_json(file):
    if not file.is_file() or file.stat().st_size > 2_000_000:
        raise Missing
    return json.loads(file.read_text(encoding="utf8"))


class Store:
    def __init__(self, root=None, backend=None):
        self.root = Path(root or os.getenv("FINSIGHT_WEB_ROOT", ROOT)).resolve()
        self.backend = backend or os.getenv("FINSIGHT_WEB_BACKEND", "sqlite")
        if self.backend not in ("sqlite", "postgres", "bigquery"):
            raise ValueError("Unknown data source")

    def file(self, day):
        return self.root / "warehouse" / f"{day.isoformat()}.sqlite"

    @contextmanager
    def connect(self, day):
        if self.backend == "sqlite":
            path = self.file(day)
            if not path.is_file():
                raise Missing
            with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=3)) as db:
                db.row_factory = sqlite3.Row
                db.execute("PRAGMA query_only=ON")
                deadline = monotonic() + 12
                db.set_progress_handler(lambda: int(monotonic() > deadline), 20000)
                yield db
        else:
            import psycopg
            from psycopg.rows import dict_row
            with psycopg.connect(os.environ["FINSIGHT_WEB_DSN"], row_factory=dict_row,
                                  connect_timeout=4) as db:
                db.execute("SET TRANSACTION READ ONLY")
                db.execute("SET LOCAL statement_timeout = '12s'")
                yield db

    def query(self, day, sql, **params):
        """SQL is owned by this module. Only bind values come from requests."""
        if ":day" in sql:
            params["day"] = day.isoformat()
        if self.backend == "bigquery":
            return self.bigquery(sql, params)
        with self.connect(day) as db:
            if self.backend == "postgres":
                sql = re.sub(r":(\w+)", r"%(\1)s", sql)
            return [clean(dict(row)) for row in db.execute(sql, params).fetchmany(400)]

    def bigquery(self, sql, params):
        from google.cloud import bigquery as bq
        from finsight.bq import Settings
        cfg = Settings.env()
        sql = re.sub(r"\b(fact_transactions|fact_settlements|dim_merchants|batches|quality)\b",
                     lambda m: f"`{cfg.ns}.{m[0]}`", sql)
        sql = re.sub(r":(\w+)", r"@\1", sql)
        bind = [bq.ScalarQueryParameter(k, "DATE" if k in ("day", "since") else
                                        "INT64" if type(v) is int else "STRING", v)
                for k, v in params.items()]
        with bq.Client(project=cfg.project, location=cfg.location) as db:
            cost = db.query(sql, job_config=bq.QueryJobConfig(dry_run=True, use_query_cache=False,
                            query_parameters=bind)).total_bytes_processed
            if cost is None or cost > cfg.limit:
                raise ValueError("Query budget exceeded")
            job = db.query(sql, job_config=bq.QueryJobConfig(maximum_bytes_billed=cfg.limit,
                           query_parameters=bind, job_timeout_ms=15000))
            return [clean(dict(row.items())) for row in job.result(timeout=20, max_results=400)]

    def dates(self):
        if self.backend == "sqlite":
            return sorted([p.stem for p in (self.root / "warehouse").glob("*.sqlite")
                           if re.fullmatch(r"\d{4}-\d{2}-\d{2}", p.stem)], reverse=True)[:365]
        rows = self.query(None, "SELECT business_date FROM batches WHERE business_date>=:since "
                          "ORDER BY business_date DESC LIMIT 365", since="2000-01-01")
        return [r["business_date"] for r in rows]

    def batch(self, day):
        sql = "SELECT batch_id FROM batches"
        if self.backend != "sqlite":
            sql += " WHERE business_date=:day"
        rows = self.query(day, sql + " LIMIT 2")
        if len(rows) != 1:
            raise Missing
        return rows[0]["batch_id"]

    def source(self, name, history=False):
        predicate = "business_date BETWEEN :since AND :day" if history else "business_date=:day"
        if self.backend == "bigquery":
            return (f"(SELECT t.* FROM (SELECT * FROM {name} WHERE {predicate}) t "
                    f"JOIN (SELECT * FROM batches WHERE {predicate}) b USING(business_date,batch_id))")
        return f"(SELECT * FROM {name} WHERE {predicate})"

    def summary(self, day):
        batch = self.batch(day)
        tx, st = self.source("fact_transactions"), self.source("fact_settlements")
        sql = f"""SELECT COUNT(*) AS transactions, SUM(amount_paise) AS transaction_paise,
               SUM(CASE WHEN status='APPROVED' THEN 1 ELSE 0 END) AS approvals,
               SUM(CASE WHEN status='APPROVED' THEN amount_paise ELSE 0 END) AS approved_paise,
               (SELECT SUM(amount_paise) FROM {st} s) AS posted_paise,
               (SELECT COUNT(*) FROM {st} s) AS settlements FROM {tx} t"""
        row = self.query(day, sql)[0]
        return dict(row, batch_id=batch, business_date=str(day),
                    net_paise=row["posted_paise"]-row["approved_paise"])

    def transactions(self, day, limit, offset, q, status, merchant, minimum):
        where, args = ["amount_paise >= :minimum"], dict(minimum=minimum)
        if q:
            where.append("LOWER(transaction_id) LIKE :search")
            args["search"] = "%" + q.lower() + "%"
        for column, value in [("status", status), ("merchant_id", merchant)]:
            if value:
                where.append(f"{column}=:{column}")
                args[column] = value
        sql = f"""SELECT transaction_id,business_date,account_id,merchant_id,status,amount_paise
                  FROM {self.source('fact_transactions')} t WHERE {" AND ".join(where)}
                  ORDER BY amount_paise DESC,transaction_id LIMIT :size OFFSET :skip"""
        return self.query(day, sql, size=limit+1, skip=offset, **args)

    def merchants(self, day, limit, offset):
        sql = f"""SELECT merchant_id,category,COUNT(*) AS approvals,SUM(amount_paise) AS volume_paise
                  FROM {self.source("fact_transactions")} t
                  JOIN {self.source("dim_merchants")} m USING(business_date,merchant_id)
                  WHERE status='APPROVED' GROUP BY merchant_id,category
                  ORDER BY volume_paise DESC,merchant_id LIMIT :size OFFSET :skip"""
        return self.query(day, sql, size=limit+1, skip=offset)

    def rolling(self, day, limit, offset):
        since = (day - timedelta(days=6)).isoformat()
        args = dict(size=limit+1, skip=offset)
        source = self.source("fact_transactions", True)
        if self.backend == "sqlite":
            # Attach at most six neighboring read-only databases to the current day.
            with self.connect(day) as db:
                scans = ["SELECT * FROM main.fact_transactions"]
                for i in range(1, 7):
                    path = self.file(day - timedelta(days=i))
                    if path.exists():
                        db.execute(f"ATTACH DATABASE ? AS d{i}", (path.as_uri()+"?mode=ro",))
                        scans.append(f"SELECT * FROM d{i}.fact_transactions")
                source = "(" + " UNION ALL ".join(scans) + ")"
                sql = self.rolling_sql(source)
                return [clean(dict(r)) for r in db.execute(sql, dict(args, day=str(day)))]
        return self.query(day, self.rolling_sql(source), since=since, **args)

    @staticmethod
    def rolling_sql(source):
        return f"""SELECT account_id,
                SUM(CASE WHEN business_date=:day THEN amount_paise ELSE 0 END) AS daily_paise,
                SUM(amount_paise) AS seven_day_paise FROM {source} t
                WHERE status='APPROVED' GROUP BY account_id HAVING MAX(business_date)=:day
                ORDER BY seven_day_paise DESC,account_id LIMIT :size OFFSET :skip"""

    def reconciliation(self, day, limit=50, offset=0, outcome=None, aggregate=False):
        tx, st = self.source("fact_transactions"), self.source("fact_settlements")
        # The two outer-join legs let SQLite index the grouped postings by key.
        sql = f"""WITH tx AS (SELECT * FROM {tx} t),
            postings AS (SELECT transaction_id,COUNT(*) AS n,SUM(amount_paise) AS posted
                         FROM {st} s GROUP BY transaction_id),
            pairs AS (
              SELECT t.transaction_id,t.status,
                     CASE WHEN t.status='APPROVED' THEN t.amount_paise ELSE 0 END AS expected_paise,
                     COALESCE(p.n,0) AS postings,COALESCE(p.posted,0) AS posted_paise
              FROM tx t LEFT JOIN postings p ON t.transaction_id=p.transaction_id
              UNION ALL
              SELECT p.transaction_id,NULL,0,p.n,p.posted FROM postings p
              LEFT JOIN tx t ON t.transaction_id=p.transaction_id WHERE t.transaction_id IS NULL),
            classified AS (SELECT *,posted_paise-expected_paise AS variance_paise,
              CASE WHEN status IS NULL THEN 'ORPHAN_SETTLEMENT'
                   WHEN status='DECLINED' AND postings>0 THEN 'UNEXPECTED_SETTLEMENT'
                   WHEN status='DECLINED' THEN 'NOT_APPLICABLE'
                   WHEN postings=0 THEN 'MISSING_SETTLEMENT'
                   WHEN postings>1 THEN 'DUPLICATE_POSTING'
                   WHEN posted_paise<>expected_paise THEN 'AMOUNT_MISMATCH'
                   ELSE 'MATCHED' END AS outcome FROM pairs) """
        if aggregate:
            return self.query(day, sql + """SELECT outcome,COUNT(*) AS records,
                SUM(variance_paise) AS net_paise,SUM(ABS(variance_paise)) AS absolute_paise
                FROM classified GROUP BY outcome ORDER BY outcome LIMIT 8""")
        sql += "SELECT * FROM classified WHERE outcome NOT IN ('MATCHED','NOT_APPLICABLE')"
        args = {}
        if outcome:
            sql += " AND outcome=:outcome"
            args["outcome"] = outcome
        return self.query(day, sql + " ORDER BY ABS(variance_paise) DESC,transaction_id LIMIT :size OFFSET :skip",
                          size=limit+1, skip=offset, **args)

    def quality(self, day):
        batch = self.batch(day)
        if self.backend == "sqlite":
            info = read_json(self.root / f"date={day}" / "manifest.json")
            if info["batch_id"] != batch:
                raise Missing
            return [dict(dataset=k, **v) for k, v in info["counts"].items()]
        return self.query(day, f"SELECT dataset,accepted,rejected FROM {self.source('quality')} q LIMIT 20")

    def history(self, limit, offset):
        if self.backend == "sqlite":
            rows = []
            for value in self.dates()[offset:offset+limit+1]:
                info = read_json(self.root / f"date={value}" / "manifest.json")
                if info["batch_id"] != self.batch(date.fromisoformat(value)):
                    raise Missing
                rows.append(dict(business_date=value, batch_id=info["batch_id"], engine=info.get("engine","pandas"),
                                 created=info["created"], transactions=info["counts"]["transactions"]["accepted"],
                                 rejected=sum(v["rejected"] for v in info["counts"].values())))
            return rows
        return self.query(None, "SELECT business_date,batch_id FROM batches WHERE business_date>=:since "
                          "ORDER BY business_date DESC LIMIT :size OFFSET :skip",
                          since="2000-01-01", size=limit+1, skip=offset)

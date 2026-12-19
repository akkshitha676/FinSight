"""Disposable local PostgreSQL experiment. Never connect to the operator's server."""
import json
import os
import secrets
import socket
import subprocess
import sys
import tempfile
from pathlib import Path
from time import perf_counter

import psycopg

from finsight.etl import prepare
from finsight.synthetic import generate_snapshot
from finsight.warehouse import ingest, migrate
from finsight.web.store import Store
from datetime import date


def measure(root, dsn, n):
    day = "2026-12-18"
    generate_snapshot(root / "raw" / day, day, n)
    folder = prepare(root, day)
    migrate(dsn)
    if ingest(dsn, folder) != "COMMITTED":
        raise RuntimeError("Expected fresh database")
    store = Store(root, "postgres")
    with psycopg.connect(dsn, autocommit=True) as db:
        db.execute("ANALYZE fact_transactions")
        db.execute("ANALYZE fact_settlements")
        live = "SELECT * FROM reconciliation_exceptions WHERE business_date=%s"
        cached = "SELECT * FROM daily_exceptions WHERE business_date=%s"
        start = perf_counter()
        db.execute("CREATE TEMP TABLE daily_exceptions AS " + live, (day,))
        build = (perf_counter()-start)*1000
        samples = {"view": [], "snapshot": []}
        reference = None
        for i in range(5):
            pair = [("view",live), ("snapshot",cached)]
            for name, sql in pair[::1 if i%2==0 else -1]:
                start = perf_counter()
                rows = db.execute(sql, (day,)).fetchall()
                samples[name].append(round((perf_counter()-start)*1000,3))
                if reference is None:
                    reference = sorted(rows)
                if sorted(rows) != reference or len(rows) != n//200:
                    raise ValueError("Reconciliation mismatch")
        result = dict(postgres=db.info.server_version, transactions=n, exceptions=len(reference),
                      build_ms=round(build,3), fetch_ms=samples, snapshot_bytes=db.execute(
                      "SELECT pg_total_relation_size('daily_exceptions')").fetchone()[0])
    when = date.fromisoformat(day)
    summary = store.summary(when)
    groups = store.reconciliation(when,aggregate=True)
    if (summary["transactions"] != n or sum(g["net_paise"] for g in groups) != summary["net_paise"]
            or not store.rolling(when,10,0) or not store.merchants(when,10,0)
            or not store.transactions(when,10,0,"T","APPROVED","",0)
            or len(store.quality(when)) != 5 or store.dates() != [day]):
        raise RuntimeError("PostgreSQL adapter mismatch")
    return result


def main():
    binaries = Path(os.getenv("FINSIGHT_PG_BIN",r"C:\Program Files\PostgreSQL\17\bin"))
    with tempfile.TemporaryDirectory(prefix="finsight-pg-") as tmp:
        root = Path(tmp)
        data = root / "db"
        with socket.socket() as probe:
            probe.bind(("127.0.0.1",0))
            port = probe.getsockname()[1]
        password = secrets.token_urlsafe(36)
        with tempfile.NamedTemporaryFile(dir=root,delete_on_close=False) as seed:
            seed.write(password.encode()+b"\n")
            seed.close()
            subprocess.run([binaries/"initdb","-D",data,"-U","audit","--auth=scram-sha-256",
                            "--pwfile="+seed.name,"--locale=C","-E","UTF8"],
                           stdout=subprocess.DEVNULL,check=True)
        ctl = [binaries/"pg_ctl","-D",data,"-w"]
        subprocess.run([*ctl,"-l",root/"pg.log","-o",f"-h 127.0.0.1 -p {port}","start"],check=True)
        try:
            dsn = f"host=127.0.0.1 port={port} user=audit dbname=postgres connect_timeout=3"
            os.environ.update(PGPASSWORD=password,FINSIGHT_TEST_DSN=dsn,FINSIGHT_WEB_DSN=dsn)
            subprocess.run([sys.executable,"-m","unittest","discover","-s","tests","-p","test_etl_warehouse.py","-v"],check=True)
            print(json.dumps(measure(root,dsn,100000)))
        finally:
            subprocess.run([*ctl,"stop","-m","fast"],check=True)


if __name__=="__main__":
    main()

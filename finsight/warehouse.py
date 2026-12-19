"""PostgreSQL transaction boundary. Use a dedicated database or search path."""
from pathlib import Path

import pandas as pd
import psycopg

from .etl import manifest
from .synthetic import FIELDS

SQL = Path(__file__).resolve().parents[1] / "sql"


def migrate(dsn):
    with psycopg.connect(dsn) as db:
        for script in sorted(SQL.glob("[0-9]*.sql")):
            db.execute(script.read_text())


def copy_dataset(db, folder, name, day, counts):
    columns = FIELDS[name].split()
    dimension = "business_date" not in columns
    table = ("dim_" if dimension else "fact_") + name
    if dimension:
        columns.insert(0, "business_date")
    total = 0
    # Identifiers come exclusively from the internal schema.
    with db.cursor().copy(f"COPY {table} ({','.join(columns)}) FROM STDIN") as stream:
        for part in sorted((folder / "curated" / name).glob("*.parquet")):
            frame = pd.read_parquet(part)
            if dimension:
                frame.insert(0, "business_date", day)
            if list(frame) != columns or not frame.business_date.eq(day).all():
                raise ValueError("Unexpected curated schema or date")
            for row in frame.itertuples(index=False, name=None):
                stream.write_row(row)
            total += len(frame)
    if total != counts["accepted"]:
        raise ValueError("Incomplete curated data")
    db.execute("INSERT INTO quality VALUES (%s,%s,%s,%s)", (day, name, total, counts["rejected"]))


def ingest(dsn, folder):
    info = manifest(folder)
    day, batch = info["business_date"], info["batch_id"]
    audit = "INSERT INTO ingestion_audit(batch_id,event,detail) VALUES (%s,%s,%s)"
    with psycopg.connect(dsn, autocommit=True) as db:
        try:
            with db.transaction():
                db.execute("INSERT INTO dim_date VALUES (%s) ON CONFLICT DO NOTHING", (day,))
                db.execute("SELECT business_date FROM dim_date WHERE business_date=%s FOR UPDATE", (day,))
                prior = db.execute("SELECT batch_id FROM batches WHERE business_date=%s", (day,)).fetchone()
                if prior and prior[0] != batch:
                    raise ValueError("Conflicting warehouse snapshot")
                event = "SKIPPED" if prior else "COMMITTED"
                if not prior:
                    db.execute("INSERT INTO batches(business_date,batch_id) VALUES (%s,%s)", (day, batch))
                    for name in FIELDS:
                        copy_dataset(db, folder, name, day, info["counts"][name])
                db.execute(audit, (batch, event, None))
            return event
        except Exception as error:
            # This insert survives the rollback. Never log connection strings or row payloads.
            try:
                db.execute(audit, (batch, "FAILED", type(error).__name__))
            except psycopg.Error as audit_error:
                error.add_note(f"Failure audit unavailable: {type(audit_error).__name__}")
            raise

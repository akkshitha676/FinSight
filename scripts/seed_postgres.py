"""Initialize only the private demo database created by Compose."""
import os
from psycopg import connect, sql

from finsight.web.demo import ROOT, prepare_demo
from finsight.warehouse import ingest, migrate


def main():
    dsn = "host=db dbname=finsight_demo user=postgres connect_timeout=5"
    prepare_demo()
    migrate(dsn)
    for folder in sorted(ROOT.glob("date=????-??-??")):
        ingest(dsn, folder)
    with connect(dsn) as db:
        if not db.execute("SELECT 1 FROM pg_roles WHERE rolname='console_reader'").fetchone():
            db.execute("CREATE ROLE console_reader LOGIN")
        db.execute(sql.SQL("ALTER ROLE console_reader PASSWORD {}").format(
            sql.Literal(os.environ["READER_PASSWORD"])))
        db.execute("ALTER ROLE console_reader SET default_transaction_read_only = on")
        db.execute("GRANT USAGE ON SCHEMA public TO console_reader")
        db.execute("GRANT SELECT ON batches, quality, dim_merchants, fact_transactions, "
                   "fact_settlements TO console_reader")


if __name__ == "__main__":
    main()

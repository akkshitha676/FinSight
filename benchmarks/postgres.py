"""PowerShell entry point: python -m benchmarks.postgres. Authentication belongs to libpq."""
import argparse
import json
import platform
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter

import psycopg
from psycopg.conninfo import make_conninfo

from finsight.etl import manifest, prepare
from finsight.synthetic import generate_snapshot
from finsight.warehouse import ingest, migrate
from .verify_pg import DAY, QUERIES, check, expected, verify, verify_counts

# Only a local disposable namespace in the test database. No development DSN fallback.
BASE = "host=localhost port=5432 dbname=finsight_test user=finsight connect_timeout=5"
SIZES = (10000, 100000, 1000000)


def boundary(db, dsn, root, reference):
    """Add two backdated snapshots after timing, then verify both window edges."""
    today = {key: value for key, _, value, _ in reference["rolling"]}
    for day in ("2026-12-11", "2026-12-12"):
        generate_snapshot(root / "raw" / day, day, 10000, seed=43 if day.endswith("11") else 42)
        check(ingest(dsn, prepare(root, day)) == "COMMITTED", "history")
    # Day -6 repeats today's seed. Day -7 has a different seed and must drop out.
    actual = db.execute("SELECT account_id,seven_day_paise FROM account_rolling "
                        "WHERE business_date=%s", (DAY,)).fetchall()
    check(dict(actual) == {k: 2*v for k, v in today.items()}, "seven-day window")


def measure(db, dsn, root, n, repeats, output):
    generate_snapshot(root / "raw" / DAY, DAY, n)
    folder = prepare(root, DAY)
    batch = manifest(folder)["batch_id"]
    start = perf_counter()
    event = ingest(dsn, folder)
    seconds = perf_counter() - start
    check(event == "COMMITTED", "first load")
    verify_counts(db, n, batch, False)
    start = perf_counter()
    check(ingest(dsn, folder) == "SKIPPED", "replay")
    replay = perf_counter() - start
    counts = verify_counts(db, n, batch, True)
    for table in counts:
        db.execute(f"ANALYZE {table}")
    reference = expected(folder, n)
    queries = {}
    for name, sql in QUERIES.items():
        samples = []
        for _ in range(repeats):
            start = perf_counter()
            rows = db.execute(sql).fetchall()
            samples.append(round((perf_counter()-start)*1000, 3))
            verify(name, rows, reference[name])
        queries[name] = dict(sql=sql, milliseconds=samples, rows=len(rows))
        if name in ("merchant", "rolling", "exceptions"):
            plan = db.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql).fetchone()[0]
            path = output / f"{n}-{name}.json"
            path.write_text(json.dumps(plan, indent=2))
            queries[name].update(plan=path.name, server_ms=plan[0]["Execution Time"])
    if n == 10000:
        boundary(db, dsn, root, reference)
    return dict(transactions=n, batch_id=batch, ingestion_seconds=round(seconds, 4),
                replay_seconds=round(replay, 4), counts_after_replay=counts,
                audit=[event, "SKIPPED"], outcomes=reference["outcomes"],
                approved_paise=reference["daily"][0][-1], queries=queries,
                history_checked=n == 10000, verified=True)


def isolated(n, repeats, output):
    schema = "bench_" + uuid.uuid4().hex
    dsn = make_conninfo(BASE, options=f"-c search_path={schema}")
    with psycopg.connect(dsn, autocommit=True) as db:
        check(db.execute("SELECT current_database(),current_user").fetchone()
              == ("finsight_test", "finsight"), "target database")
        print("Temporary schema", schema, flush=True)
        db.execute(f"CREATE SCHEMA {schema}")
        try:
            check(db.execute("SELECT current_schema()").fetchone() == (schema,), "schema")
            migrate(dsn)
            with tempfile.TemporaryDirectory(dir=output) as tmp:
                return measure(db, dsn, Path(tmp), n, repeats, output)
        finally:
            # Only the unique namespace created by this invocation.
            db.execute(f"DROP SCHEMA {schema} CASCADE")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sizes", nargs="+", type=int, choices=SIZES, default=SIZES)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if args.repeats < 1 or len(set(args.sizes)) != len(args.sizes):
        parser.error("Use positive repeats and distinct sizes")
    output = Path("benchmarks/runs") / uuid.uuid4().hex
    output.mkdir(parents=True)
    print("Report directory", output, flush=True)
    with psycopg.connect(BASE) as db:
        version = db.execute("SHOW server_version").fetchone()[0]
        work_mem = db.execute("SHOW work_mem").fetchone()[0]
    report = dict(started=datetime.now(timezone.utc).isoformat(), postgres=version,
                  work_mem=work_mem, python=platform.python_version(), os=platform.platform(),
                  psycopg=psycopg.__version__, seed=42, requested=args.sizes, runs=[])
    for n in args.sizes:
        print("Preparing", n, flush=True)
        result = isolated(n, args.repeats, output)
        report["runs"].append(result)
        temp = output / "summary.tmp"
        temp.write_text(json.dumps(report, indent=2))
        temp.replace(output / "summary.json")
        print(n, "verified, ingestion seconds", result["ingestion_seconds"], flush=True)


if __name__ == "__main__":
    try:
        main()
    except psycopg.Error as error:
        # Avoid echoing connection parameters or server-provided payloads.
        raise SystemExit(f"PostgreSQL error: {type(error).__name__}, SQLSTATE {error.sqlstate}") from None

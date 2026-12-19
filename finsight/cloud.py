"""BigQuery CLI. Local export never constructs an authenticated client."""
import argparse
from datetime import date
from pathlib import Path

from google.cloud import bigquery, storage

from . import bq
from .etl import manifest, prepare
from .google_sql import queries
from .lake import TABLES, publish


def verify_demo(client, cfg, day, folder):
    """Single-day synthetic acceptance check against the PostgreSQL reference."""
    from benchmarks.verify_pg import expected, verify

    info = manifest(folder)
    counts = info["counts"]
    n = counts["transactions"]["accepted"]
    if not n or n % 1000:
        raise ValueError("Use complete blocks of 1,000 synthetic transactions")
    reference = expected(folder, n, day)
    sizes = {TABLES[k]: c["accepted"] for k, c in counts.items()}
    sizes.update(dim_date=1, quality=len(TABLES))
    reference["counts"] = list(sizes.items())
    state = bq.state(client, cfg, day)
    wanted = {**sizes, "batches": 1, "batch_claims": 1}
    if sorted(state) != sorted((k, info["batch_id"], v) for k, v in wanted.items()):
        raise ValueError("Remote state differs from the expected local batch")
    for name, sql in queries(cfg.project, cfg.dataset).items():
        rows = bq.query(client, cfg, day, sql)
        verify(name, rows, reference[name])
        print(name, len(rows), "verified")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["export", "setup", "load", "dry-run", "verify", "report"])
    parser.add_argument("--date", type=date.fromisoformat)
    parser.add_argument("--root", type=Path, default=Path("data/phase2"))
    parser.add_argument("--mode", choices=["sandbox", "full"], default="sandbox")
    args = parser.parse_args()
    day = args.date
    if args.action != "setup" and not day:
        parser.error("--date is required")
    cache = args.root / "lake"
    if args.action == "export":
        publish(prepare(args.root, day.isoformat()), cache)
        print(cache)
        return
    cfg = bq.Settings.env()
    client = bigquery.Client(project=cfg.project, location=cfg.location)
    if args.action == "setup":
        bq.setup(client, cfg)
        print("Warehouse schema checked")
    elif args.action in ("dry-run", "report"):
        for name, sql in queries(cfg.project, cfg.dataset).items():
            if args.action == "dry-run":
                print(name, bq.query(client, cfg, day, sql, dry=True), "estimated bytes")
            else:
                rows = bq.query(client, cfg, day, sql)
                print(name, len(rows), "rows", rows[:3])
    else:
        folder = prepare(args.root, day.isoformat())
        if args.action == "verify":
            verify_demo(client, cfg, day, folder)
            return
        remote = None
        if args.mode == "full":
            from .lake import GCS
            if not cfg.bucket:
                parser.error("Full mode requires FINSIGHT_BUCKET")
            bucket = storage.Client(project=cfg.project).get_bucket(cfg.bucket)
            if bucket.location.upper() != cfg.location.upper():
                raise ValueError("Bucket location must match dataset location")
            remote = GCS(bucket)
        files = publish(folder, cache, remote)
        print(bq.ingest(client, cfg, day, manifest(folder)["batch_id"], files, args.mode))


if __name__ == "__main__":
    main()

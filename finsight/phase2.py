"""Command line for the daily snapshot."""
import argparse
import os
from datetime import date
from pathlib import Path

from .etl import prepare
from .synthetic import generate_snapshot
from .warehouse import ingest, migrate


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["generate", "prepare", "migrate", "load"])
    parser.add_argument("--date", type=date.fromisoformat)
    parser.add_argument("--root", type=Path, default=Path("data/phase2"))
    parser.add_argument("--count", type=int, default=10000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--engine", choices=["pandas", "pyspark"], default="pandas",
                        help="Engine used by prepare. Existing snapshots are reused.")
    args = parser.parse_args()
    if args.action == "migrate":
        return migrate(os.environ["FINSIGHT_DSN"])
    if not args.date:
        parser.error("--date required")
    day = args.date.isoformat()
    if args.action == "generate":
        raw = args.root / "raw" / day
        if raw.exists():
            parser.error("Raw directory already exists. Choose a fresh root or date.")
        generate_snapshot(raw, day, args.count, args.seed)
        print(raw)
    elif args.action == "prepare":
        print(prepare(args.root, day, engine=args.engine) / "manifest.json")
    else:
        print(ingest(os.environ["FINSIGHT_DSN"], args.root / f"date={day}"))


if __name__ == "__main__":
    main()

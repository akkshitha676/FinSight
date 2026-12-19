"""Cold local comparison. Each engine and size runs in its own Python process."""
import argparse
import json
import os
import platform
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from time import perf_counter

import pandas
import pyarrow
import pyarrow.compute as pc
import pyarrow.parquet as pq

from finsight.etl import manifest, prepare
from finsight.synthetic import generate_snapshot

DAY = "2026-12-18"


def measure(root, engine):
    stats = {"plans": {}} if engine == "pyspark" else {}
    start = perf_counter()
    folder = prepare(root, DAY, engine=engine, metrics=stats)
    stats["total_s"] = perf_counter() - start
    for key in ("startup_s", "transform_s", "write_s", "total_s"):
        stats[key] = round(stats[key], 4)
    info = manifest(folder)
    stats["counts"] = info["counts"]
    stats["batch_id"] = info["batch_id"]
    stats["amounts_paise"] = {}
    stats["curated_files"] = {}
    for name, counts in info["counts"].items():
        files = list((folder / "curated" / name).glob("*.parquet"))
        stats["curated_files"][name] = len(files)
        if sum(pq.read_metadata(p).num_rows for p in files) != counts["accepted"]:
            raise ValueError(f"Incomplete {name}")
        if name in ("transactions", "settlements"):
            stats["amounts_paise"][name] = sum(
                pc.sum(pq.ParquetFile(p).read(columns=["amount_paise"])[0]).as_py() or 0
                for p in files)
    (root / "result.json").write_text(json.dumps(stats))


def compare(n):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        raw = root / "pandas/raw" / DAY
        generate_snapshot(raw, DAY, n, seed=42)
        shutil.copytree(raw, root / "pyspark/raw" / DAY)
        run = dict(transactions=n, input_bytes=sum(p.stat().st_size for p in raw.iterdir()))
        for engine in ("pandas", "pyspark"):
            print(n, engine, flush=True)
            subprocess.run([sys.executable, "-m", "benchmarks.pandas_vs_spark", "--worker", engine,
                            "--root", str(root / engine)], check=True)
            run[engine] = json.loads((root / engine / "result.json").read_text())
            print(engine, run[engine]["total_s"], flush=True)
        for k in ("batch_id", "counts", "amounts_paise"):
            if run["pandas"][k] != run["pyspark"][k]:
                raise ValueError(f"Engine mismatch: {k}")
        counts = run["pandas"]["counts"]
        if (counts["transactions"]["accepted"] != n or counts["settlements"]["accepted"] != n
                or sum(c["rejected"] for c in counts.values()) != 3*n//1000):
            raise ValueError("Unexpected synthetic counts")
        return run


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sizes = [10000, 100000, 1000000]
    parser.add_argument("--sizes", nargs="+", choices=sizes, type=int, default=sizes)
    parser.add_argument("--output", type=Path, default=Path("benchmarks/spark-runs/pandas-vs-spark.json"))
    parser.add_argument("--worker", choices=["pandas", "pyspark"], help=argparse.SUPPRESS)
    parser.add_argument("--root", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        measure(args.root, args.worker)
        return
    mem = os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE") if hasattr(os, "sysconf") else None
    cpu = platform.processor()
    if Path("/proc/cpuinfo").exists():
        cpu = next((line.split(":", 1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
                    if line.startswith("model name")), cpu)
    report = dict(platform=platform.platform(), cpu=cpu, logical_processors=os.cpu_count(),
                  visible_ram_bytes=mem, python=platform.python_version(), pandas=pandas.__version__,
                  pyarrow=pyarrow.__version__, seed=42, day=DAY, requested=args.sizes,
                  methodology="One local run per engine per size, Pandas first. Fresh processes, uncontrolled OS cache. "
                  "ETL total includes hashes, session startup and stop, execution, writes and publication. "
                  "Excludes CSV generation, Python process launch and output verification. "
                  "Transform includes reading, validation and materialization. Writes include output projections. "
                  "Plans show physical operators before caching. No database or cloud activity.", runs=[])
    args.output.parent.mkdir(parents=True, exist_ok=True)
    for n in args.sizes:
        report["runs"].append(compare(n))
        tmp = args.output.with_suffix(".tmp")
        tmp.write_text(json.dumps(report, indent=2) + "\n")
        tmp.replace(args.output)


if __name__ == "__main__":
    main()

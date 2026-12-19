"""Run from repository root with python -m benchmarks.pandas_etl."""
import json
import platform
import tempfile
from pathlib import Path
from time import perf_counter

import pandas
import pyarrow

from finsight.etl import prepare, manifest
from finsight.synthetic import generate_snapshot

day = "2026-12-18"
result = dict(os=platform.platform(), cpu=platform.processor(), python=platform.python_version(),
              pandas=pandas.__version__, pyarrow=pyarrow.__version__, chunk_rows=50000,
              scope="One local run each, CSV generation then ETL through Parquet including hashes. No PostgreSQL or SQL timings. OS cache uncontrolled.",
              runs=[])
Path("data").mkdir(exist_ok=True)
for n in (10000, 100000, 1000000):
    with tempfile.TemporaryDirectory(dir="data") as tmp:
        root = Path(tmp)
        raw = root / "raw" / day
        start = perf_counter()
        generate_snapshot(raw, day, n)
        generated = perf_counter()
        snapshot = prepare(root, day)
        end = perf_counter()
        counts = manifest(snapshot)["counts"]
        assert counts["transactions"]["accepted"] == n
        assert counts["settlements"]["accepted"] == n
        assert sum(c["rejected"] for c in counts.values()) == 3 * (n // 1000)
        assert sum(len(pandas.read_parquet(p)) for p in
                   (snapshot / "curated/transactions").glob("*.parquet")) == n
        result["runs"].append(dict(transactions=n, input_bytes=sum(p.stat().st_size for p in raw.iterdir()),
                                   generation_seconds=round(generated-start, 3),
                                   etl_seconds=round(end-generated, 3), counts=counts))
        Path("benchmarks/pandas-etl.json").write_text(json.dumps(result, indent=2))
        print(n, end-generated, flush=True)

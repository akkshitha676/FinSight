import argparse
import json
from pathlib import Path
from .generate import generate
from .pipeline import load, report

p = argparse.ArgumentParser(description="FinSight local financial reconciliation prototype")
p.add_argument("--date", required=True)
p.add_argument("--input", type=Path, default=Path("data/raw"))
p.add_argument("--db", type=Path, default=Path("data/finsight.db"))
p.add_argument("--output", type=Path, default=Path("data/report.json"))
p.add_argument("--count", type=int, default=10000)
p.add_argument("--seed", type=int, default=42)
p.add_argument("action", choices=["generate", "load", "report", "demo"])
a = p.parse_args()
if a.action in ("generate", "demo"):
    generate(a.input, a.date, a.count, a.seed)
if a.action in ("load", "demo"):
    print(load(a.db, a.input, a.date))
if a.action in ("report", "demo"):
    result = report(a.db, a.date)
    a.output.parent.mkdir(parents=True, exist_ok=True)
    a.output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps({k: v for k, v in result.items() if k != "exceptions"}, indent=2))

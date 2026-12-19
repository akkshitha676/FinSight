"""Stage only the code needed for the local Pandas DAG in the Astro CLI context."""
from pathlib import Path
from shutil import copyfile

repo = Path(__file__).resolve().parents[1]
project = repo / "astro"
for folder in ("include/state", "plugins", "dags"):
    (project / folder).mkdir(exist_ok=True, parents=True)
for name in ("dags/finsight_daily.py", "finsight/__init__.py", "finsight/etl.py",
             "finsight/synthetic.py", "finsight/workflow.py", "sql/002_analytics.sql",
             "finsight/anomaly.py", "finsight/financial_report.py", "finsight/explanations.py",
             "sql/behavior_features.sql", "config/financial_report.yaml"):
    target = project / name if name.startswith("dags/") else project / "include" / name
    target.parent.mkdir(parents=True, exist_ok=True)
    copyfile(repo / name, target)
print("Prepared astro/ for local Docker development with Pandas and SQLite.")

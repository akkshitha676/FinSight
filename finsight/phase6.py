"""Local synthetic experiment, report publication and offline demo."""
import argparse
import json
from datetime import date
from pathlib import Path

from .explanations import Gemini
from .financial_report import RULES, publish
from .workflow import STAGES, execute


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("experiment", "demo", "report"))
    parser.add_argument("--root", type=Path, default=Path("data/phase6"))
    parser.add_argument("--date", type=date.fromisoformat, default=date(2026, 12, 18))
    parser.add_argument("--count", type=int, default=10000)
    parser.add_argument("--seed", type=int, default=42, help="Experiment-only generator seed")
    parser.add_argument("--rules", type=Path, default=RULES)
    parser.add_argument("--provider", choices=("offline", "gemini"), default="offline")
    parser.add_argument("--without-scores", action="store_true", help="Publish a financial-only packet")
    args = parser.parse_args()
    root, day = args.root, args.date.isoformat()
    if args.action != "experiment" and args.seed != 42:
        parser.error("Reports use the daily workflow's fixed generator seed 42")
    if args.action == "demo":
        params = dict(count=args.count, engine="pandas", anomalies=True,
                      max_reject_rate=0.01, min_settlement_ratio=0.95)
        for stage in STAGES:
            if stage == "anomaly_detection":
                break
            execute(stage, root, day, params)
    if args.action != "report":
        from .anomaly import experiment
        result = experiment(root, day, args.count, args.seed, existing=args.action == "demo")
        print(json.dumps(result["methods"], indent=2))
    if args.action != "experiment":
        provider = Gemini() if args.provider == "gemini" else None
        path = publish(root, day, args.rules, provider, include_scores=not args.without_scores)
        print(path)


if __name__ == "__main__":
    main()

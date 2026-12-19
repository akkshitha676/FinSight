"""Synthetic-only, chronological experiment. Scores have no operational authority."""
import hashlib
import json
import platform
import sqlite3
import tempfile
from contextlib import closing
from datetime import date, timedelta
from pathlib import Path
from time import perf_counter

import numpy as np
import pandas as pd
import sklearn
from sklearn.ensemble import IsolationForest
from sklearn.metrics import (auc, average_precision_score, confusion_matrix,
                             precision_recall_curve, precision_recall_fscore_support)

from .etl import manifest, prepare, publication_workspace
from .synthetic import generate_snapshot

SQL = Path(__file__).resolve().parents[1] / "sql/behavior_features.sql"
FEATURES = ["log_amount", "account_prior_count", "prior_mean_paise", "prior_std_paise",
            "prior_24h_paise", "account_5m", "merchant_5m", "amount_z", "pair_frequency"]
KEYS = ["business_date", "transaction_id"]
MODEL = dict(n_estimators=120, max_samples=512, contamination="auto", random_state=42, n_jobs=1)


def transactions(folder, planned):
    frame = pd.read_parquet(folder / "curated/transactions")
    # The base generator has no timestamps. Assign a strictly ordered synthetic clock.
    number = frame.transaction_id.str.slice(1).astype("int64")
    day = date.fromisoformat(manifest(folder)["business_date"])
    # The planned count is fixed before generation. Do not use future observed volume.
    if len(frame) != planned or number.min() != 0 or number.max() != planned - 1:
        raise ValueError("Expected a complete generated day")
    frame["event_us"] = day.toordinal() * 86400000000 + number * 86400000000 // planned
    return frame


def features(frame):
    columns = KEYS + ["account_id", "merchant_id", "event_us", "amount_paise"]
    if frame.event_us.duplicated().any() or frame.duplicated(KEYS).any():
        raise ValueError("Synthetic event order and keys must be unique")
    with closing(sqlite3.connect(":memory:")) as db:
        frame[columns].to_sql("events", db, index=False)
        x = pd.read_sql_query(SQL.read_text(), db)
    mean = x.prior_mean_paise.fillna(0)
    std = np.sqrt((x.pop("prior_mean_square").fillna(0) - mean**2).clip(lower=0))
    x["prior_mean_paise"] = mean
    x["prior_std_paise"] = std
    x["amount_z"] = ((x.amount_paise - mean) / std.clip(lower=1000)).where(x.account_prior_count >= 5, 0)
    x["pair_frequency"] = x.prior_pair_count / x.account_prior_count.clip(lower=1)
    x["log_amount"] = np.log1p(x.amount_paise)
    return x


def split(x, validation, test):
    if not x.event_us.is_monotonic_increasing or not validation < test:
        raise ValueError("Unordered split")
    days = x.business_date
    masks = [days < validation, (days >= validation) & (days < test), days >= test]
    if not all(m.any() for m in masks):
        raise ValueError("Each time window must contain observations")
    return masks


def account_features(frame):
    """One opening profile per active account/day, excluding all current-day amounts."""
    daily = (frame.groupby(["account_id", "business_date"], as_index=False)
             .agg(count=("amount_paise", "size"), total=("amount_paise", "sum")))
    daily["date"] = pd.to_datetime(daily.business_date)
    daily = daily.sort_values(["account_id", "date"]).reset_index(drop=True)
    groups = daily.groupby("account_id", sort=False)
    profile = daily[["account_id", "business_date"]].copy()
    profile["prior_count"] = groups["count"].cumsum() - daily["count"]
    prior = groups.total.cumsum() - daily.total
    profile["prior_avg_paise"] = prior / profile.prior_count.clip(lower=1)
    # Integer cumulative totals and search positions avoid float rounding of money.
    windows = []
    for _, part in groups:
        dates = part.date.to_numpy()
        start = dates.searchsorted(dates - np.timedelta64(7, "D"))
        sums = np.r_[np.int64(0), part.total.to_numpy().cumsum()]
        windows.append(sums[:-1] - sums[start])
    profile["prior_7d_paise"] = np.concatenate(windows)
    return profile


def rule_score(x):
    # Fixed scaling, no statistics estimated from validation or test rows.
    return np.maximum.reduce([x.amount_z.clip(lower=0) / 4, x.account_5m / 2, x.merchant_5m / 4,
                              (x.prior_pair_count == 0) * x.amount_z.clip(lower=0) / 2])


def threshold(y, scores):
    if len(np.unique(y)) != 2:
        raise ValueError("Validation must include both classes")
    p, r, thresholds = precision_recall_curve(y, scores)
    f1 = 2*p*r / np.maximum(p+r, 1e-15)
    return float(thresholds[np.argmax(f1[:-1])])


def metrics(y, scores, cutoff, scenarios):
    predicted = scores >= cutoff
    p, r, f1, _ = precision_recall_fscore_support(y, predicted, average="binary", zero_division=0)
    prec, rec, _ = precision_recall_curve(y, scores)
    return dict(precision=float(p), recall=float(r), f1=float(f1), pr_auc=float(auc(rec, prec)),
                average_precision=float(average_precision_score(y, scores)),
                confusion_matrix=confusion_matrix(y, predicted, labels=[0, 1]).tolist(),
                by_scenario={s: dict(rows=int(sum(scenarios == s)),
                                     flagged=int(predicted[scenarios == s].sum()))
                             for s in sorted(set(scenarios))})


def evaluate(frame, truth, validation, test):
    start = perf_counter()
    x = features(frame)
    feature_seconds = perf_counter() - start
    train, valid, held = split(x, validation, test)
    model = IsolationForest(**{**MODEL, "max_samples": min(MODEL["max_samples"], int(train.sum()))})
    start = perf_counter()
    model.fit(x.loc[train, FEATURES])
    fit_seconds = perf_counter() - start
    # Attach independent truth only after fitting. Preserve event ordering.
    labels = x[KEYS].merge(truth, how="left", on=KEYS, validate="one_to_one").scenario
    if labels.isna().any() or len(labels) != len(truth):
        raise ValueError("Incomplete label coverage")
    y = labels.ne("normal").to_numpy()
    if len(np.unique(y[held])) != 2:
        raise ValueError("Test window needs both classes")
    results = dict(features=FEATURES, model_parameters=model.get_params(), feature_seconds=feature_seconds,
                   splits={name: dict(first=str(x.business_date[mask].min()), last=str(x.business_date[mask].max()),
                                      rows=int(mask.sum()), anomalies=int(y[mask].sum()))
                           for name, mask in zip(("train", "validation", "test"), (train, valid, held))},
                   methods={})
    output = x.loc[held, KEYS].copy()
    for name, scorer in (("rules", rule_score), ("isolation_forest", lambda rows: -model.score_samples(rows[FEATURES]))):
        cutoff = threshold(y[valid], scorer(x.loc[valid]))
        sample = x.loc[held]
        start = perf_counter()
        scores = scorer(sample)
        elapsed = perf_counter() - start
        results["methods"][name] = dict(training_seconds=fit_seconds if name == "isolation_forest" else 0,
                                        inference_seconds=elapsed, threshold=cutoff,
                                        **metrics(y[held], scores, cutoff, labels[held].to_numpy()))
        output[name + "_score"] = scores
        output[name + "_flag"] = scores >= cutoff
    return results, output


def experiment(root, day, count=10000, seed=42, test_days=2, existing=False):
    """Eight training days, two validation days, then one or more held-out days."""
    if count < 1000 or count > 1000000 or test_days < 1:
        raise ValueError("Use 1,000 to 1,000,000 transactions per day")
    end = date.fromisoformat(day)
    first = end - timedelta(days=9+test_days)
    frames, labels, lineage = [], [], []
    with tempfile.TemporaryDirectory() as tmp:
        for i in range(10 + test_days):
            current = (first + timedelta(days=i)).isoformat()
            use_existing = existing and current == day
            base = root if use_existing else Path(tmp)
            raw = base / "raw" / current
            if not use_existing:
                generate_snapshot(raw, current, count, seed, behavioral=True)
            folder = prepare(base, current)
            path = raw / "behavior_labels.csv"
            frames.append(transactions(folder, count))
            labels.append(pd.read_csv(path))
            lineage.append(dict(day=current, batch_id=manifest(folder)["batch_id"],
                                labels_sha256=hashlib.sha256(path.read_bytes()).hexdigest()))
    result, scores = evaluate(pd.concat(frames, ignore_index=True), pd.concat(labels, ignore_index=True),
                              (first + timedelta(days=8)).isoformat(), (first + timedelta(days=10)).isoformat())
    accounts = account_features(pd.concat(frames, ignore_index=True))
    result.update(seed=seed, generator="behavior-v1", rows_per_day=count, sources=lineage,
                  python=platform.python_version(), pandas=pd.__version__, sklearn=sklearn.__version__,
                  selection="Maximum validation F1 per method. Test matrix rows true, columns predicted [0,1].",
                  limitations="Synthetic event times and injected patterns. Simulated history, no real fraud labels.")
    target = root / "experiments" / day / f"seed-{seed}"
    target.mkdir(parents=True, exist_ok=True)
    with publication_workspace(target) as tmp:
        accounts.to_parquet(tmp / "account_features.parquet", index=False)
        scores.to_parquet(tmp / "scores.parquet", index=False)
        result["scores_sha256"] = hashlib.sha256((tmp / "scores.parquet").read_bytes()).hexdigest()
        (tmp / "metrics.json").write_text(json.dumps(result, indent=2) + "\n")
        for name in ("account_features.parquet", "scores.parquet", "metrics.json"):
            (tmp / name).replace(target / name)
    return result

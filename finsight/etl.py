"""Validate bounded CSV chunks and publish one immutable directory per day."""
import hashlib
import json
import os
import shutil
import tempfile
import uuid
from contextlib import contextmanager
from datetime import date, datetime, timezone
from pathlib import Path
from time import perf_counter

import pandas as pd

from .synthetic import FIELDS


@contextmanager
def publication_workspace(parent):
    """Keep published files on the destination volume with its Windows ACLs."""
    if os.name != "nt":
        with tempfile.TemporaryDirectory(dir=parent) as tmp:
            yield Path(tmp)
        return

    # Python 3.13 applies a private ACL to TemporaryDirectory (mode 0700).
    # Renames and hard links retain it. Normal mkdir inherits the parent's ACL.
    work = Path(parent) / (".publish-" + uuid.uuid4().hex)
    work.mkdir()
    try:
        yield work
    finally:
        shutil.rmtree(work)


def fingerprint(source, day):
    digest = hashlib.sha256(day.encode())
    for name in FIELDS:
        with (source / f"{name}.csv").open("rb") as stream:
            digest.update(hashlib.file_digest(stream, "sha256").digest())
    return digest.hexdigest()


def validate(frame, day, keys, seen):
    """First valid ID wins. Unmatched settlement references remain observable."""
    clean = frame.apply(lambda col: col.str.strip())
    reason = pd.Series("", index=frame.index, dtype="string")

    def reject(mask, code):
        reason.loc[mask & reason.eq("")] = code

    reject(clean.eq("").any(axis=1), "missing")
    for col in clean:
        if col.endswith("_id"):
            reject(~clean[col].str.fullmatch("[A-Za-z0-9_-]{1,64}"), "invalid_id")
        if col in keys:
            reject(~clean[col].isin(keys[col]), "unknown_" + col)
    if "business_date" in clean:
        alt = date.fromisoformat(day).strftime("%d/%m/%Y")
        reject(~clean.business_date.isin([day, alt]), "invalid_date")
        clean["business_date"] = day
        reject(~clean.amount_paise.str.fullmatch("0*[1-9][0-9]{0,17}"), "invalid_amount")
    if "status" in clean:
        clean["status"] = clean.status.str.upper()
        reject(~clean.status.isin(["APPROVED", "DECLINED"]), "invalid_status")
    ids = clean.iloc[:, 0]
    if seen:
        reject(ids.map(seen.__contains__).astype(bool), "duplicate")
    valid = ids[reason.eq("")]
    reason.loc[valid.index[valid.duplicated()]] = "duplicate"
    good = clean.loc[reason.eq("")].copy()
    if "amount_paise" in good:
        good["amount_paise"] = good.amount_paise.astype("int64")
    seen.update(good.iloc[:, 0])
    bad = frame.loc[reason.ne("")].copy()
    bad["reason"] = reason.loc[bad.index]
    if len(good) + len(bad) != len(frame):
        raise ValueError("Row accounting mismatch")
    return good, bad


def transform(source, work, day, chunk_size, metrics=None):
    def write(frame, path):
        started = perf_counter()
        frame.to_parquet(path, index=False)
        if metrics is not None:
            metrics["write_s"] += perf_counter() - started

    keys, counts = {}, {}
    for name, fields in FIELDS.items():
        seen = set()
        counts[name] = {"accepted": 0, "rejected": 0}
        for layer in ("staging", "curated", "quarantine"):
            (work / layer / name).mkdir(parents=True)
        with pd.read_csv(source / f"{name}.csv", dtype="string", na_filter=False,
                         chunksize=chunk_size, encoding_errors="strict") as reader:
            for i, frame in enumerate(reader):
                if list(frame) != fields.split() or not isinstance(frame.index, pd.RangeIndex):
                    raise ValueError(f"Invalid schema for {name}")
                part = f"part-{i:05}.parquet"
                write(frame, work / "staging" / name / part)
                good, bad = validate(frame, day, keys, seen)
                counts[name]["accepted"] += len(good)
                counts[name]["rejected"] += len(bad)
                if len(bad):
                    write(bad, work / "quarantine" / name / part)
                write(good, work / "curated" / name / part)
        if name in ("customers", "accounts", "merchants"):
            keys[fields.split()[0]] = seen
    return counts


def prepare(root, day, chunk_size=50000, *, engine="pandas", spark=None, metrics=None):
    """Both engines share source fingerprints, conflict checks and atomic publication."""
    if engine not in ("pandas", "pyspark"):
        raise ValueError("Unknown ETL engine")
    if date.fromisoformat(day).isoformat() != day:
        raise ValueError("Expected YYYY-MM-DD")
    source = root / "raw" / day
    target = root / f"date={day}"
    batch = fingerprint(source, day)
    if target.exists():
        if manifest(target)["batch_id"] != batch:
            raise ValueError("Conflicting daily snapshot")
        return target
    with publication_workspace(root) as tmp:
        work = tmp / "snapshot"
        stats = {} if metrics is None else metrics
        stats.update(startup_s=0.0, write_s=0.0)
        if engine == "pandas":
            started = perf_counter()
            counts = transform(source, work, day, chunk_size, stats)
            stats["transform_s"] = perf_counter() - started - stats["write_s"]
        else:
            from .spark_etl import run
            counts = run(source, work, day, spark, stats)
        if fingerprint(source, day) != batch:
            raise ValueError("Source changed during ingestion")
        info = dict(batch_id=batch, business_date=day, counts=counts, engine=engine,
                    created=datetime.now(timezone.utc).isoformat())
        (work / "manifest.json").write_text(json.dumps(info, indent=2))
        work.rename(target)
    return target


def manifest(folder):
    return json.loads((folder / "manifest.json").read_text())

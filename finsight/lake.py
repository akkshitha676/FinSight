"""Immutable Parquet publication to local disk or a pre-existing GCS bucket."""
import hashlib
import os
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from google.api_core.exceptions import PreconditionFailed

from .etl import manifest, publication_workspace
from .synthetic import FIELDS

TABLES = {k: ("fact_" if "business_date" in v else "dim_") + k for k, v in FIELDS.items()}
COLUMNS = {TABLES[k]: [c for c in fields.split() if c != "business_date"]
           for k, fields in FIELDS.items()}
COLUMNS.update(dim_date=["year_no", "month_no"], quality=["dataset", "accepted", "rejected"],
               batch_claims=[], batches=[])
INTEGERS = {"amount_paise", "year_no", "month_no", "accepted", "rejected"}


def schema(name):
    return pa.schema([("business_date", pa.date32()), ("batch_id", pa.string())] +
                     [(c, pa.int64() if c in INTEGERS else pa.string()) for c in COLUMNS[name]])


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


class Local:
    def __init__(self, root):
        self.root = Path(root)

    def put(self, key, path):
        target = self.root / key
        target.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.link(path, target)
        except FileExistsError:
            if digest(target) != digest(path):
                raise ValueError(f"Immutable object differs: {key}")
        return target


class GCS:
    def __init__(self, bucket):
        self.bucket = bucket

    def put(self, key, path):
        blob = self.bucket.blob(key)
        checksum = digest(path)
        blob.metadata = {"sha256": checksum}
        try:
            blob.upload_from_filename(str(path), if_generation_match=0, checksum="crc32c")
        except PreconditionFailed:
            blob.reload()
            if (blob.metadata or {}).get("sha256") != checksum:
                raise ValueError(f"Immutable object differs: {key}") from None
        return f"gs://{self.bucket.name}/{key}"


def parts(folder, layer, name):
    for part in sorted((folder / layer / name).glob("*.parquet")):
        yield pq.ParquetFile(part).read()


def curated(folder, name, day, batch, counts):
    common = dict(business_date=day, batch_id=batch)
    if name in TABLES.values():
        source = next(k for k, v in TABLES.items() if v == name)
        for table in parts(folder, "curated", source):
            if "business_date" in table.column_names:
                if len(table) and not pc.all(pc.equal(table["business_date"], day.isoformat())).as_py():
                    raise ValueError("Wrong business date")
            fields = schema(name)
            yield pa.Table.from_arrays(
                [pa.array([day]*len(table), type=pa.date32()), pa.array([batch]*len(table), type=pa.string())]
                + [table[c].cast(fields.field(c).type) for c in COLUMNS[name]], schema=fields)
    else:
        rows = [common]
        if name == "dim_date":
            rows = [dict(common, year_no=day.year, month_no=day.month)]
        if name == "quality":
            rows = [dict(common, dataset=k, **counts[k]) for k in FIELDS]
        yield pa.Table.from_pylist(rows, schema=schema(name))


def publish(folder, cache, remote=None):
    """Stage once per object on the same volume, then optionally mirror to GCS."""
    info = manifest(folder)
    day, batch = date.fromisoformat(info["business_date"]), info["batch_id"]
    counts = info["counts"]
    cache = Path(cache)
    cache.mkdir(parents=True, exist_ok=True)
    local = Local(cache)
    prefix = f"v1/date={day}/batch={batch}"
    with publication_workspace(cache) as tmp:
        def save(key, path):
            target = local.put(f"{prefix}/{key}", path)
            return remote.put(f"{prefix}/{key}", target) if remote else target

        for source in FIELDS:
            for layer in ("staging", "quarantine"):
                total = 0
                for i, table in enumerate(parts(folder, layer, source)):
                    total += len(table)
                    path = Path(tmp) / f"{layer}-{source}-{i}.parquet"
                    if layer == "staging":
                        # Preserve the parsed CSV strings before trimming or normalizing.
                        raw = Path(tmp) / f"raw-{source}-{i}.parquet"
                        pq.write_table(table, raw)
                        save(f"raw/{source}/{i}.parquet", raw)
                        table = pa.table({c: pc.utf8_trim_whitespace(table[c])
                                          for c in table.column_names})
                    pq.write_table(table, path)
                    save(f"{layer}/{source}/{i}.parquet", path)
                expected = counts[source]["rejected"]
                if layer == "staging":
                    expected += counts[source]["accepted"]
                if total != expected:
                    raise ValueError(f"Incomplete {layer} for {source}")

        files = {}
        sizes = {TABLES[k]: counts[k]["accepted"] for k in FIELDS}
        sizes.update(dim_date=1, quality=len(FIELDS), batch_claims=1, batches=1)
        for name in COLUMNS:
            path = Path(tmp) / f"{name}.parquet"
            with pq.ParquetWriter(path, schema(name)) as writer:
                for table in curated(folder, name, day, batch, counts):
                    writer.write_table(table)
            if pq.read_metadata(path).num_rows != sizes[name]:
                raise ValueError(f"Incomplete {name}")
            files[name] = (save(f"curated/{name}.parquet", path), sizes[name])
        return files

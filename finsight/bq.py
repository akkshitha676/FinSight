"""Append one immutable, explicitly claimed business date using load jobs only."""
import hashlib
import os
import re
from dataclasses import dataclass

from google.api_core.exceptions import Conflict, NotFound
from google.cloud import bigquery as bq

from .google_sql import namespace
from .lake import COLUMNS, INTEGERS

CLUSTERS = {
    "fact_transactions": ["account_id", "merchant_id", "transaction_id"],
    "fact_settlements": ["transaction_id", "settlement_id"],
    "dim_accounts": ["account_id", "customer_id"],
    "dim_merchants": ["merchant_id"], "dim_customers": ["customer_id"],
    "quality": ["dataset"],
}


@dataclass(frozen=True)
class Settings:
    project: str
    dataset: str
    location: str
    limit: int
    bucket: str = ""

    @classmethod
    def env(cls):
        return cls(os.environ["FINSIGHT_PROJECT"], os.environ["FINSIGHT_DATASET"],
                   os.environ["FINSIGHT_LOCATION"], int(os.environ["FINSIGHT_MAX_BYTES"]),
                   os.getenv("FINSIGHT_BUCKET", ""))

    def __post_init__(self):
        namespace(self.project, self.dataset)
        if self.limit <= 0 or not self.location:
            raise ValueError("Positive byte limit and location required")

    @property
    def ns(self):
        return namespace(self.project, self.dataset)


def definition(cfg, name):
    fields = [bq.SchemaField("business_date", "DATE"), bq.SchemaField("batch_id", "STRING")]
    fields.extend(bq.SchemaField(c, "INTEGER" if c in INTEGERS else "STRING") for c in COLUMNS[name])
    table = bq.Table(f"{cfg.ns}.{name}", schema=fields)
    table.time_partitioning = bq.TimePartitioning(field="business_date")
    table.require_partition_filter = True
    if name in CLUSTERS:
        table.clustering_fields = CLUSTERS[name]
    return table


def setup(client, cfg):
    dataset = client.get_dataset(cfg.ns)
    if dataset.location.upper() != cfg.location.upper():
        raise ValueError("Dataset location mismatch")
    for name in COLUMNS:
        required = definition(cfg, name)
        actual = client.create_table(required, exists_ok=True)
        if (actual.schema != required.schema or not actual.time_partitioning
                or actual.time_partitioning.field != "business_date"
                or actual.time_partitioning.type_ != "DAY" or not actual.require_partition_filter
                or actual.clustering_fields != required.clustering_fields):
            raise ValueError(f"Incompatible table: {name}")


def query(client, cfg, day, sql, dry=False):
    params = [bq.ScalarQueryParameter("day", "DATE", day)]
    config = bq.QueryJobConfig(use_legacy_sql=False, use_query_cache=False, dry_run=True,
                               query_parameters=params)
    estimate = client.query(sql, job_config=config, location=cfg.location).total_bytes_processed
    if estimate is None or estimate > cfg.limit:
        raise ValueError(f"Query estimate {estimate} exceeds limit or is unknown")
    if dry:
        return estimate
    config = bq.QueryJobConfig(use_legacy_sql=False, maximum_bytes_billed=cfg.limit,
                               query_parameters=params)
    return [tuple(row) for row in client.query(sql, job_config=config, location=cfg.location).result()]


def state(client, cfg, day):
    sql = " UNION ALL ".join(
        f"SELECT '{name}' AS entity,batch_id,COUNT(*) AS n FROM `{cfg.ns}.{name}` "
        "WHERE business_date=@day GROUP BY batch_id" for name in COLUMNS)
    return query(client, cfg, day, sql)


def load_part(client, cfg, day, batch, name, source, count, mode):
    target = f"{cfg.ns}.{name}${day:%Y%m%d}"
    identity = f"v1|{cfg.location}|{target}|{batch}|{mode}"
    config = bq.LoadJobConfig(source_format="PARQUET", create_disposition="CREATE_NEVER",
                              write_disposition="WRITE_EMPTY")
    for attempt in range(5):
        key = "fs_" + hashlib.sha256(f"{identity}|{attempt}".encode()).hexdigest()
        kwargs = dict(job_config=config, job_id=key, location=cfg.location)
        try:
            job = client.get_job(key, location=cfg.location)
        except NotFound:
            try:
                if mode == "full":
                    job = client.load_table_from_uri(source, target, **kwargs)
                else:
                    with source.open("rb") as stream:
                        job = client.load_table_from_file(stream, target, **kwargs)
            except Conflict:
                job = client.get_job(key, location=cfg.location)
        if str(job.destination) != target:
            raise ValueError("Unexpected load job destination")
        if job.state == "DONE" and job.error_result:
            continue
        job.result()
        if job.output_rows != count:
            raise ValueError(f"Row count mismatch for {name}")
        return
    raise RuntimeError(f"Failed job retry limit for {name}")


def ingest(client, cfg, day, batch, files, mode):
    if mode not in ("sandbox", "full") or not re.fullmatch("[0-9a-f]{64}", batch):
        raise ValueError("Invalid mode or batch")
    if files.keys() != COLUMNS.keys():
        raise ValueError("Incomplete file set")
    if mode == "full" and (not cfg.bucket or any(
            not str(path).startswith(f"gs://{cfg.bucket}/") for path, _ in files.values())):
        raise ValueError("Expected configured bucket")
    wanted = {k: size for k, (_, size) in files.items() if size}

    def existing():
        rows = state(client, cfg, day)
        if any(b != batch or wanted.get(k) != n for k, b, n in rows):
            raise ValueError("Conflicting snapshot or wrong row count")
        return {k: n for k, _, n in rows}

    present = existing()
    if "batches" in present:
        if present != wanted:
            raise ValueError("Incomplete committed partition")
        return "SKIPPED"
    if present and "batch_claims" not in present:
        raise ValueError("Unclaimed data")
    for name in ["batch_claims"] + [k for k in wanted if k not in ("batch_claims", "batches")]:
        if name not in present:
            load_part(client, cfg, day, batch, name, *files[name], mode)
            if name == "batch_claims" and existing() != {"batch_claims": 1}:
                raise ValueError("Claim was not exclusive")
    if existing() != {k: v for k, v in wanted.items() if k != "batches"}:
        raise ValueError("Incomplete partition before publication")
    load_part(client, cfg, day, batch, "batches", *files["batches"], mode)
    if existing() != wanted:
        raise ValueError("Publication verification failed")
    return "COMMITTED"

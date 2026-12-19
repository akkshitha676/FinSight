"""Optional local Spark engine. All validation expressions run on the JVM."""
import csv
import os
import sys
from contextlib import redirect_stdout
from datetime import date
from io import StringIO
from pathlib import Path
from time import perf_counter

from .synthetic import FIELDS


def session():
    private = Path(sys.prefix) / "jdk"
    if (private / "bin/java").is_file():
        os.environ.setdefault("JAVA_HOME", str(private))
    from pyspark.sql import SparkSession
    return (SparkSession.builder.master("local[2]").appName("FinSight")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.memory", "2g")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.files.minPartitionNum", "1")
            .config("spark.sql.files.maxPartitionBytes", "512m")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.adaptive.enabled", "false")
            .getOrCreate())


def classify(spark, path, columns, keys, day):
    from pyspark.sql import Window, functions as f, types as t

    with path.open(encoding="utf-8-sig", newline="") as stream:
        if next(csv.reader(stream), None) != columns:
            raise ValueError(f"Invalid schema for {path.stem}")
    schema = t.StructType([t.StructField(c, t.StringType(), True) for c in columns])
    # Generated records occupy one line. The line reader accepts mixed LF/CRLF.
    # Capture source order before any join or shuffle for first-valid deduplication.
    raw = (spark.read.schema(schema).options(header=True, multiLine=False, escape='"',
                                            mode="FAILFAST", enforceSchema=False)
           .csv(path.resolve().as_uri()).fillna(""))
    frame = raw.select(f.monotonically_increasing_id().alias("_ordinal"),
                       f.struct(*columns).alias("_raw"),
                       *[f.regexp_replace(c, r"(?U)^\s+|\s+$", "").alias(c) for c in columns])
    reasons = [f.when(f.least(*[f.length(c) for c in columns]) == 0, "missing")]
    for c in columns:
        if c.endswith("_id"):
            reasons.append(f.when(~f.col(c).rlike("^[A-Za-z0-9_-]{1,64}$"), "invalid_id"))
        if c in keys:
            marker = "_known_" + c
            lookup = keys[c].withColumn(marker, f.lit(True))
            frame = frame.join(f.broadcast(lookup), c, "left")
            reasons.append(f.when(f.col(marker).isNull(), "unknown_" + c))
    if "business_date" in columns:
        alt = date.fromisoformat(day).strftime("%d/%m/%Y")
        reasons.append(f.when(~f.col("business_date").isin(day, alt), "invalid_date"))
        reasons.append(f.when(~f.col("amount_paise").rlike("^0*[1-9][0-9]{0,17}$"), "invalid_amount"))
    if "status" in columns:
        frame = frame.withColumn("status", f.upper("status"))
        reasons.append(f.when(~f.col("status").isin("APPROVED", "DECLINED"), "invalid_status"))

    frame = frame.withColumn("_error", f.coalesce(*reasons))
    window = Window.partitionBy(columns[0], f.col("_error").isNull()).orderBy("_ordinal")
    duplicate = f.when(f.row_number().over(window) > 1, "duplicate")
    frame = frame.withColumn("reason", f.coalesce("_error", duplicate))
    if "business_date" in columns:
        frame = frame.withColumn("business_date", f.lit(day)).withColumn(
            "amount_paise", f.when(f.col("reason").isNull(),
                                   f.regexp_replace("amount_paise", "^0+", "").cast("long")))
    return frame.select("_raw", *columns, "reason")


def transform(spark, source, work, day, stats):
    from pyspark.sql import Observation, functions as f

    counts, keys, cached = {}, {}, []
    stats["partitions"] = {}
    try:
        for name, fields in FIELDS.items():
            cols = fields.split()
            rows = classify(spark, source / f"{name}.csv", cols, keys, day)
            if "plans" in stats:
                plan = StringIO()
                with redirect_stdout(plan):
                    rows.explain(mode="formatted")
                # The physical tree precedes details containing source paths.
                stats["plans"][name] = plan.getvalue().split("\n\n", 1)[0].strip()
            rows.persist()
            cached.append(rows)
            # Materialize the cache and collect quality metrics on the JVM in one pass.
            observation = Observation()
            total = rows.observe(observation, f.count("reason").alias("rejected")).count()
            rejected = observation.get["rejected"]
            counts[name] = dict(accepted=total-rejected, rejected=rejected)
            good = rows.filter("reason IS NULL").select(*cols)
            dimension = "business_date" not in cols
            if dimension:
                keys[cols[0]] = good.select(cols[0])
            stats["partitions"][name] = rows.rdd.getNumPartitions()
            outputs = {"staging": rows.select("_raw.*"), "curated": good,
                       "quarantine": rows.filter("reason IS NOT NULL").select("_raw.*", "reason")}
            started = perf_counter()
            for layer, data in outputs.items():
                target = work / layer / name
                if layer == "quarantine" and not rejected:
                    target.mkdir(parents=True)
                    continue
                if dimension or layer == "quarantine":
                    data = data.coalesce(1)
                data.write.mode("errorifexists").parquet(target.resolve().as_uri())
            stats["write_s"] += perf_counter() - started
            if not dimension:
                rows.unpersist(blocking=True)
                cached.pop()
    finally:
        for frame in cached:
            frame.unpersist(blocking=True)
    return counts


def run(source, work, day, spark, stats):
    owned = spark is None
    if owned:
        start = perf_counter()
        spark = session()
        stats["startup_s"] = perf_counter() - start
    try:
        ctx = spark.sparkContext
        stats.update(version=spark.version, master=ctx.master,
                     java=ctx._jvm.java.lang.System.getProperty("java.runtime.version"),
                     driver_memory=ctx.getConf().get("spark.driver.memory"),
                     shuffle_partitions=int(spark.conf.get("spark.sql.shuffle.partitions")))
        start = perf_counter()
        counts = transform(spark, source, work, day, stats)
        stats["transform_s"] = perf_counter() - start - stats["write_s"]
        return counts
    finally:
        if owned:
            spark.stop()

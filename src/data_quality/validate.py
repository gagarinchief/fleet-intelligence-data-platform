"""Build Spark predicates from the trusted, versioned contract and policy files."""

import time
from functools import reduce
from operator import and_

from pyspark.sql import Window
from pyspark.sql import functions as F

from src.data_quality.policy import CONFIG, Result
from src.generators.fleet import Settings
from src.lake import CONTRACTS, exists, read
from src.observability.metrics import persist
from src.warehouse.db import connect


def predicates(names):
    rules = {}
    for name in names:
        fields = CONTRACTS[name]
        required = [
            F.col(k).isNotNull() & (F.length(F.col(k)) > 0 if v == "string" else F.lit(True))
            for k, v in fields.items()
            if k not in CONFIG["optional"]
        ]
        rules[name] = {
            "schema": ~F.col("malformed"),
            "required": reduce(and_, required),
            **{k: F.expr(expr) for k, expr in CONFIG["checks"].get(name, {}).items()},
        }
    return rules


def failures(rules):
    return F.array_compact(
        F.array(
            *[
                F.when((F.col("dataset") == name) & ~F.coalesce(ok, F.lit(False)), F.lit(rule))
                for name, checks in rules.items()
                for rule, ok in checks.items()
            ]
        )
    )


def reference(frame, stream, size):
    spark = frame.sparkSession
    if stream:
        # Membership in the same deterministic fleet domain as the master generator.
        ids = spark.range(size).select(
            F.format_string("V%07d", "id").alias("vehicle_id"), F.lit(True).alias("known")
        )
        return (
            frame.join(ids, "vehicle_id", "left")
            .withColumn("ref_ok", F.col("known") & (F.col("broker_key") == F.col("vehicle_id")))
            .drop("known")
        )
    groups = (
        frame.filter("dataset='groups' and size(problems)=0")
        .select("day", "fleet_group")
        .distinct()
        .withColumn("known_group", F.lit(True))
    )
    linked = frame.join(groups, ["day", "fleet_group"], "left")
    ids = (
        linked.filter("dataset='vehicles' and known_group and size(problems)=0")
        .select("day", "vehicle_id")
        .distinct()
        .withColumn("known_vehicle", F.lit(True))
    )
    return (
        linked.join(ids, ["day", "vehicle_id"], "left")
        .withColumn(
            "ref_ok",
            F.when(F.col("dataset") == "groups", True)
            .when(F.col("dataset") == "vehicles", F.col("known_group"))
            .otherwise(F.col("known_vehicle")),
        )
        .drop("known_group", "known_vehicle")
    )


def classify(frame, names, stream=False):
    rules = predicates(names)
    df = reference(frame.withColumn("problems", failures(rules)), stream, Settings.env().size)
    df = df.withColumn(
        "problems",
        F.when(F.col("ref_ok"), F.col("problems")).otherwise(
            F.array_append("problems", "references")
        ),
    )
    if stream:
        keys = ["dataset", "event_id"]
        if exists(df.sparkSession, "silver/events"):
            known = read(df.sparkSession, "silver/events").select(
                *keys, F.col("origin").alias("first_origin")
            )
            df = df.join(known, keys, "left")
        else:
            df = df.withColumn("first_origin", F.lit(None).cast("string"))
        prior = F.col("first_origin").isNotNull() & (F.col("origin") != F.col("first_origin"))
        order = ["received_at", "partition", "offset"]
    else:
        df = df.withColumn(
            "entity",
            F.expr(
                "case dataset when 'groups' then fleet_group when 'vehicles' then vehicle_id when 'trips' then trip_id else maintenance_id end"
            ),
        )
        keys = ["dataset", "day", "entity"]
        prior = F.lit(False)
        order = ["origin"]
    warnings = [k for k, (level, _) in CONFIG["policy"].items() if level == "warning"]
    df = df.withColumn(
        "invalid", F.size(F.array_except("problems", F.array(*[F.lit(x) for x in warnings]))) > 0
    )
    rank = F.row_number().over(Window.partitionBy(*keys).orderBy("invalid", *order))
    df = (
        df.withColumn("duplicate", ~F.col("invalid") & ((rank > 1) | prior))
        .withColumn(
            "problems",
            F.when(F.col("duplicate"), F.array_append("problems", "duplicate")).otherwise(
                F.col("problems")
            ),
        )
        .drop("entity", "first_origin", "ref_ok")
    )
    return df, {n: [*checks, "references", "duplicate"] for n, checks in rules.items()}


def counts(df, rules, stream):
    source_time = F.col("event_timestamp") if stream else F.col("day").cast("timestamp")
    metrics = [
        F.max(F.when(F.expr("not invalid and not duplicate"), source_time)).alias("newest"),
        F.avg(F.col("received_at").cast("double")).alias("publish_time"),
        F.count("*").alias("n"),
        F.sum(F.col("invalid").cast("long")).alias("bad"),
        *[
            F.sum(F.array_contains("problems", key).cast("long")).alias(key)
            for key in sorted({k for keys in rules.values() for k in keys})
        ],
    ]
    if stream:
        metrics.extend(
            [
                F.max("age_seconds").alias("age"),
                F.sum(F.expr("int(age_seconds>600 and not invalid and not duplicate)")).alias(
                    "late_valid"
                ),
            ]
        )
    rows = df.groupBy("dataset").agg(*metrics).collect()
    results = [Result(r.dataset, k, r.n, r[k]) for r in rows for k in rules[r.dataset]]
    total = sum(r.n for r in rows)
    rejected = sum(r.bad for r in rows)
    dup = sum(r["duplicate"] for r in rows)
    latest = max((r.age for r in rows if r.age is not None), default=None) if stream else None
    observations = [(r.dataset, r.newest, r.publish_time if stream else None) for r in rows]
    return (
        results,
        observations,
        dict(
            received=total,
            rejected=rejected,
            processed=total - rejected - dup,
            reference_rows=sum(r.n - r.bad - r["duplicate"] for r in rows if r.dataset == "groups"),
            duplicates=dup,
            late=sum(r["late_valid"] or 0 for r in rows) if stream else 0,
            freshness_seconds=latest,
        ),
    )


def volume(df, days):
    groups = {
        (r.day, r.dataset): r["count"]
        for r in df.filter("not invalid and not duplicate")
        .groupBy("day", "dataset")
        .count()
        .collect()
    }
    size = Settings.env().size
    return [
        Result(
            "vehicles",
            "completeness",
            len(days),
            sum(groups.get((d, "vehicles"), 0) != size for d in days),
        ),
        Result(
            "trips",
            "volume",
            len(days),
            sum(groups.get((d, "trips"), 0) < size * CONFIG["min_trips_per_vehicle"] for d in days),
        ),
    ]


def audit(frame, names, state, days=None):
    begin = time.monotonic()
    stream = days is None
    df, rules = classify(frame, names, stream)
    df = df.cache()
    try:
        results, observations, stats = counts(df, rules, stream)
        state.update(stats)
        if not stream:
            results.extend(volume(df, days))
        persist(state["run"], results, observations)
        if stats["rejected"]:
            with connect() as db, db.cursor() as cur:
                invalid = df.where("invalid").selectExpr(
                    "origin", "dataset", "payload", "array_join(problems,',') reason"
                )
                cur.executemany(
                    """insert into quarantine(origin,dataset,payload,reason,run_id)
                    values(%s,%s,%s,%s,%s) on conflict(origin) do nothing""",
                    (tuple(row) + (state["run"],) for row in invalid.toLocalIterator()),
                )
        state["quality_seconds"] = time.monotonic() - begin
        blocked = [r.name for r in results if r.status == "FAIL"]
        if blocked:
            raise ValueError("Quality gate blocked publication: " + ",".join(blocked))
        return df, results
    except BaseException:
        df.unpersist()
        raise


def valid(df):
    return df.filter("not invalid and not duplicate").drop(
        "payload", "problems", "invalid", "duplicate", "malformed", "uri"
    )

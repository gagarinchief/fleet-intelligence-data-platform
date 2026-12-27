import json
import os
import socket
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

ROOT = "s3a://fleet/"
CONTRACTS = json.loads(Path("schemas/contracts.json").read_text())


def session(name: str) -> SparkSession:
    cores = int(os.getenv("SPARK_CORES", "3"))
    options = {
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.shuffle.partitions": str(cores),
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.databricks.delta.snapshotPartitions": "2",
        "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
        "spark.hadoop.fs.s3a.access.key": os.environ["MINIO_ROOT_USER"],
        "spark.hadoop.fs.s3a.secret.key": os.environ["MINIO_ROOT_PASSWORD"],
        "spark.hadoop.fs.s3a.fast.upload.buffer": "disk",
        "spark.sql.warehouse.dir": "/tmp/warehouse",
        "spark.ui.enabled": "false",
        "spark.ui.showConsoleProgress": "false",
        "spark.driver.extraJavaOptions": "-XX:ActiveProcessorCount=4",
    }
    master = os.getenv("FLEET_MASTER") or f"local[{cores}]"
    if os.getenv("FLEET_EVENTS"):
        options.update(
            {
                "spark.eventLog.enabled": "true",
                "spark.eventLog.dir": os.environ["FLEET_EVENTS"],
                "spark.redaction.regex": "(?i)secret|password|token|access[.]?key|credential",
            }
        )
    if master.startswith("spark://"):
        address = socket.gethostbyname(socket.gethostname())
        os.environ["SPARK_LOCAL_IP"] = address
        options.update(
            {
                "spark.driver.host": address,
                "spark.driver.bindAddress": "0.0.0.0",
                "spark.cores.max": str(cores),
                "spark.executor.cores": "1",
                "spark.executor.memory": "1536m",
                "spark.executor.extraJavaOptions": "-XX:ActiveProcessorCount=1",
            }
        )
    builder = SparkSession.builder.master(master).appName(name)
    for k, v in options.items():
        builder = builder.config(k, v)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def read(spark, name):
    return spark.read.format("delta").load(ROOT + name)


def exists(spark, name):
    return DeltaTable.isDeltaTable(spark, ROOT + name)


def replace(df: DataFrame, name: str, start, end):
    condition = f"day >= '{start}' AND day < '{end}'"
    (
        df.repartition(min((end - start).days, int(os.getenv("SPARK_CORES", "3"))), "day")
        .write.format("delta")
        .partitionBy("day")
        .mode("overwrite")
        .option("replaceWhere", condition)
        .save(ROOT + name)
    )


def merge(df: DataFrame, name: str, keys: list[str]):
    path = ROOT + name
    if not exists(df.sparkSession, name):
        df.coalesce(1).write.format("delta").save(path)
    else:
        (
            DeltaTable.forPath(df.sparkSession, path)
            .alias("t")
            .merge(df.coalesce(1).alias("s"), " AND ".join(f"t.{key}=s.{key}" for key in keys))
            .whenNotMatchedInsertAll()
            .execute()
        )


def parse(raw: DataFrame, names: list[str]) -> DataFrame:
    fields = {k: v for name in names for k, v in CONTRACTS[name].items()}
    schema = ", ".join(f"{n} {t}" for n, t in fields.items()) + ", _corrupt_record STRING"
    typed = raw.withColumn(
        "body", F.from_json("payload", schema, {"mode": "PERMISSIVE", "allowSingleQuotes": "false"})
    )
    return typed.select(
        "*",
        *[
            F.trim("body." + n).alias(n) if t == "string" else F.col("body." + n).alias(n)
            for n, t in fields.items()
        ],
        (F.col("body").isNull() | F.col("body._corrupt_record").isNotNull()).alias("malformed"),
    ).drop("body")

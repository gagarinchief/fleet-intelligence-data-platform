from pyspark.sql import functions as F

from src.lake import ROOT, parse

NAMES = ["telemetry", "diagnostics"]


def kafka(spark):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", ",".join(NAMES))
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 50000)
        .load()
        .selectExpr(
            "topic dataset",
            "CAST(value AS STRING) payload",
            "timestamp received_at",
            "partition",
            "offset",
            "CAST(key AS STRING) broker_key",
            "concat_ws('/',topic,partition,offset) origin",
        )
    )


def bronze(df, epoch):
    (
        df.coalesce(1)
        .write.format("delta")
        .mode("append")
        .option("txnAppId", "fleet-events-v1")
        .option("txnVersion", epoch)
        .save(ROOT + "bronze/events")
    )
    return (
        parse(df, NAMES)
        .withColumn("day", F.to_date("event_timestamp"))
        .withColumn(
            "age_seconds", F.col("received_at").cast("long") - F.col("event_timestamp").cast("long")
        )
    )

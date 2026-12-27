"""Self-contained EMR Serverless entry point. Upload only this file."""

import sys


def transform(spark, source, destination):
    from pyspark.sql import functions as F

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    trips = (
        spark.read.schema(
            "trip_id string, start_timestamp timestamp, distance decimal(16,2), idle_duration int"
        )
        .option("mode", "FAILFAST")
        .json(source)
    )
    invalid = trips.where(
        "trip_id is null or trim(trip_id)='' or start_timestamp is null or distance is null "
        "or distance<=0 or idle_duration is null or idle_duration<0"
    )
    if invalid.take(1) or trips.groupBy("trip_id").count().where("count>1").take(1):
        raise ValueError("Invalid or duplicate trip")
    daily = trips.groupBy(F.to_date("start_timestamp").alias("trip_day")).agg(
        F.count("*").alias("trips"),
        F.sum((F.col("distance") * 100).cast("long")).alias("distance_hundredths"),
        F.sum("idle_duration").alias("idle_minutes"),
    )
    if not daily.take(1):
        raise ValueError("Empty trip input")
    daily.write.mode("errorifexists").parquet(destination)


if __name__ == "__main__":
    from pyspark.sql import SparkSession

    session = SparkSession.builder.appName("fleet-trip-day").getOrCreate()
    try:
        transform(session, *sys.argv[1:])
    finally:
        session.stop()

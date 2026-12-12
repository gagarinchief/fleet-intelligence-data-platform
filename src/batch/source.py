from pyspark.sql import functions as F

from src.generators.landing import days
from src.lake import ROOT, parse, read, replace

NAMES = ["vehicles", "trips", "maintenance", "groups"]


def ingest(spark, start, end, replay=False):
    if not replay:
        paths = [
            ROOT + f"landing/{day}/{name}.json.gz" for day in days(start, end) for name in NAMES
        ]
        raw = (
            spark.read.text(paths)
            .select(
                F.col("value").alias("payload"),
                F.input_file_name().alias("uri"),
                F.current_timestamp().alias("received_at"),
            )
            .withColumn("dataset", F.regexp_extract("uri", r"/([a-z]+)\.json", 1))
            .withColumn("day", F.to_date(F.regexp_extract("uri", r"/(\d{4}-\d{2}-\d{2})/", 1)))
            .withColumn("origin", F.sha2(F.concat("uri", "payload"), 256))
        )
        replace(raw, "bronze/batch", start, end)
    source = read(spark, "bronze/batch").where((F.col("day") >= start) & (F.col("day") < end))
    return parse(source, NAMES)

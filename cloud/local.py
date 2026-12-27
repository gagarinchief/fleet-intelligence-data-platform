"""Use the same transformation and validation SQL on MinIO and Spark SQL."""

import json
from uuid import uuid4

from pyspark.sql import functions as F

from cloud.job import transform
from cloud.sample import query, sample, verify
from src.initialize import storage
from src.lake import session


def main():
    run = uuid4().hex
    files, expected = sample()
    client = storage()
    for path in files:
        client.fput_object("fleet", f"emr/raw/{run}/{path.parent.name}.json.gz", str(path))
    spark = session("fleet-cloud-local")
    try:
        dest = f"s3a://fleet/emr/curated/{run}/"
        transform(spark, f"s3a://fleet/emr/raw/{run}/", dest)
        spark.read.parquet(dest).withColumn("run_id", F.lit(run)).createOrReplaceTempView(
            "emr_trip_day"
        )
        actual = [[str(row[0]), *row[1:]] for row in spark.sql(query(run)).collect()]
        print(json.dumps({"engine": "Spark SQL on MinIO", "run": run, **verify(expected, actual)}))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

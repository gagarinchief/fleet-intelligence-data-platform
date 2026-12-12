from datetime import date

from src.batch.source import ingest
from src.lake import read, session
from src.streaming.source import kafka


def test_trip_slice():
    spark = session("trip-smoke")
    try:
        records = ingest(spark, date(2026, 1, 5), date(2026, 1, 6))
        assert records.filter("dataset='trips' and distance>0 and operating_duration>0").count() > 0
        assert records.filter("malformed").count() == 0
        assert read(spark, "bronze/batch").count() >= 124
    finally:
        spark.stop()


def test_kafka_slice():
    spark = session("kafka-smoke")
    counts = []

    def check(frame, _):
        from src.lake import parse

        counts.append(parse(frame, ["telemetry", "diagnostics"]).filter("malformed").count())

    try:
        job = kafka(spark).writeStream.foreachBatch(check).trigger(availableNow=True).start()
        assert job.awaitTermination(150)
        assert sum(counts) >= 1
    finally:
        spark.stop()

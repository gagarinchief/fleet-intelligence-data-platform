"""One driver owns both independent checkpoint directories and the events table."""

import argparse
import json
import os
import signal
from pathlib import Path
from time import sleep

from pyspark.sql import functions as F

from src.lake import ROOT, exists, session
from src.streaming.source import kafka

STATE = "/opt/airflow/checkpoints"


def windows(spark):
    return (
        spark.readStream.format("delta")
        .load(ROOT + "silver/events")
        .filter("age_seconds <= 600")
        .withWatermark("event_timestamp", "10 minutes")
        .groupBy(F.window("event_timestamp", "5 minutes"), "dataset")
        .agg(F.count("*").alias("events"), F.avg("speed").alias("mean_speed"))
        .selectExpr("window.start AS starts", "dataset", "events", "mean_speed")
    )


def start(frame, sink, name, once, mode="append"):
    stream = (
        frame.writeStream.queryName(name)
        .outputMode(mode)
        .foreachBatch(sink)
        .option("checkpointLocation", f"{STATE}/{name}")
    )
    trigger = (
        {"availableNow": True}
        if once
        else {"processingTime": os.getenv("STREAM_INTERVAL", "30 seconds")}
    )
    return stream.trigger(**trigger).start()


def run(once=False):
    from src.observability.metrics import owner

    with owner("stream"):
        _consume(once)


def _consume(once):
    from src.streaming.process import process, write_windows

    spark = session("fleet-stream")
    stopping = False

    def stop(*_):
        nonlocal stopping
        stopping = True

    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, stop)
    queries = []
    try:
        queries.append(start(kafka(spark), process, "ingest", once))
        if once:
            queries[0].awaitTermination()
            if exists(spark, "silver/events"):
                queries.append(start(windows(spark), write_windows, "windows", True, "update"))
                queries[-1].awaitTermination()
            return
        seen = {}
        while not stopping:
            for query in queries:
                if not query.isActive:
                    raise query.exception() or RuntimeError(f"{query.name} terminated")
                p = query.lastProgress
                if p and p["batchId"] != seen.get(query.name):
                    seen[query.name] = p["batchId"]
                    print(
                        json.dumps(
                            {
                                k: p.get(k)
                                for k in (
                                    "name",
                                    "batchId",
                                    "numInputRows",
                                    "processedRowsPerSecond",
                                    "eventTime",
                                    "stateOperators",
                                )
                            }
                        )
                    )
            if len(queries) == 1 and exists(spark, "silver/events"):
                queries.append(start(windows(spark), write_windows, "windows", False, "update"))
            Path("/tmp/stream-alive").touch()
            sleep(2)
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    run(parser.parse_args().once)

"""Scrape persisted attempts and broker watermarks. Never synthesize missing samples."""

from threading import Event, Lock

from confluent_kafka import Consumer, TopicPartition
from prometheus_client import CollectorRegistry, start_http_server
from prometheus_client.core import GaugeMetricFamily

from src.warehouse.db import connect

QUERIES = [
    (
        "last_success_timestamp_seconds",
        "Last completed successful run",
        ["pipeline"],
        "select pipeline,extract(epoch from max(ended)) from pipeline_run where status='SUCCESS' group by 1",
    ),
    (
        "failed_runs_24h",
        "Failures in the trailing day",
        ["pipeline"],
        "select pipeline,count(*) filter(where status='FAILED') from pipeline_run where started>now()-interval '24 hours' group by pipeline",
    ),
    (
        "duration_seconds",
        "Latest successful run elapsed time",
        ["pipeline"],
        "select distinct on(pipeline) pipeline,seconds from operations where status='SUCCESS' order by pipeline,ended desc",
    ),
    (
        "rows_per_second",
        "Latest successful input throughput",
        ["pipeline"],
        "select distinct on(pipeline) pipeline,rows_per_second from operations where status='SUCCESS' order by pipeline,ended desc",
    ),
    (
        "age_minutes",
        "Minutes since newest accepted source time",
        ["dataset"],
        "select dataset,age_minutes from dataset_health",
    ),
    (
        "validation_delay_seconds",
        "Mean publication to validation time",
        ["dataset"],
        "select dataset,mean_publish_to_check_s from dataset_health",
    ),
    (
        "quality_ratio",
        "Latest observed check pass ratio",
        ["dataset"],
        """select distinct on(dataset) dataset,sum(passed)::float/nullif(sum(evaluated),0) from fact_data_quality group by dataset,run_id order by dataset,max(executed) desc""",
    ),
    (
        "quarantine_open",
        "Unresolved payloads",
        [],
        "select count(*) from quarantine where resolved_at is null",
    ),
    (
        "work_orders_open",
        "Current open orders captured by CDC",
        [],
        "select count(*) from current_work_orders where status='OPEN'",
    ),
]


class FleetCollector:
    def __init__(self, consumer):
        self.consumer = consumer
        self.lock = Lock()

    def collect(self):
        with connect() as db:
            for name, description, labels, sql in QUERIES:
                metric = GaugeMetricFamily("fleet_" + name, description, labels=labels)
                for *keys, value in db.execute(sql):
                    if value is not None:
                        metric.add_metric(keys, float(value))
                yield metric
            progress = db.execute("""select topic,partition_id,next_offset from kafka_progress p
                    join pipeline_run r using(run_id) where r.status='SUCCESS'""").fetchall()
        lag = GaugeMetricFamily(
            "fleet_kafka_lag",
            "Broker end minus last observed successful Silver offset",
            labels=["topic", "partition"],
        )
        with self.lock:
            for topic, partition, offset in progress:
                watermarks = self.consumer.get_watermark_offsets(
                    TopicPartition(topic, partition), timeout=3
                )
                if watermarks:
                    lag.add_metric([topic, str(partition)], watermarks[1] - offset)
        yield lag


if __name__ == "__main__":
    consumer = Consumer(
        {
            "bootstrap.servers": "kafka:9092",
            "group.id": "fleet-metrics",
            "enable.auto.commit": False,
        }
    )
    registry = CollectorRegistry()
    registry.register(FleetCollector(consumer))
    start_http_server(9010, registry=registry)
    Event().wait()

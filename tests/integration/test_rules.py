import json
from datetime import UTC, date, datetime

import pytest
from pyspark.sql import functions as F

from src.batch.source import NAMES
from src.data_quality.validate import classify, volume
from src.generators.fleet import FAULTS, Settings, batch, event
from src.lake import parse, session


@pytest.fixture(scope="module")
def spark():
    driver = session("rules")
    yield driver
    driver.stop()


def test_event_rules(spark):
    now = datetime(2026, 1, 1, 13, tzinfo=UTC)
    rows = []
    for i, fault in enumerate(FAULTS):
        for topic, key, payload in event(Settings(), i, now, "rule", fault):
            rows.append((topic, key, payload, now, 0, len(rows), str(len(rows))))
    for field, val in [("engine_status", "Broken"), ("engine_temperature", 120.0), ("speed", 42.0)]:
        topic, key, raw = event(Settings(), len(rows) + 20, now, "check", "")[0]
        row = json.loads(raw)
        row.update(engine_status="Idle", speed=0.0)
        row[field] = val
        rows.append((topic, key, json.dumps(row), now, 0, len(rows), str(len(rows))))
    frame = spark.createDataFrame(
        rows,
        "dataset string,broker_key string,payload string,received_at timestamp,partition int,offset long,origin string",
    )
    names = ["telemetry", "diagnostics"]
    parsed = parse(frame, names).withColumn(
        "age_seconds", F.expr("unix_timestamp(received_at)-unix_timestamp(event_timestamp)")
    )
    checked, _ = classify(parsed, names, True)
    by_offset = {r.offset: r for r in checked.collect()}
    for i, reason in [
        (1, "duplicate"),
        (2, "required"),
        (3, "schema"),
        (4, "range"),
        (5, "freshness"),
        (7, "references"),
        (8, "schema"),
        (9, "category"),
        (10, "hot_engine"),
        (11, "business"),
    ]:
        assert reason in by_offset[i].problems
    assert not by_offset[5].invalid and not by_offset[6].invalid


def test_missing_day_and_batch_integrity(spark):
    day = date(2026, 1, 5)
    rows = []
    for name, row in batch(day, Settings()):
        if name == "trips":
            row["idle_duration"] = 999
        if name == "maintenance":
            row["maintenance_status"] = "Bad"
        if name == "vehicles" and row["vehicle_id"] == "V0000000":
            row["fleet_group"] = "Missing"
        rows.append((name, day, json.dumps(row), str(len(rows))))
    checked, _ = classify(
        parse(spark.createDataFrame(rows, ["dataset", "day", "payload", "origin"]), NAMES), NAMES
    )
    checked.cache()
    try:
        problems = {r.dataset: r.problems for r in checked.where("invalid").collect()}
        assert "business" in problems["trips"] and "category" in problems["maintenance"]
        assert "references" in problems["vehicles"]
        assert [x.status for x in volume(checked, [day])] == ["FAIL", "FAIL"]
    finally:
        checked.unpersist()

import json
from datetime import date

import pytest

from src.data_quality.policy import CONFIG, Result
from src.generators.fleet import Settings
from src.generators.landing import days, files
from src.ingestion import producer
from src.observability import metrics


def test_one_bad_event_does_not_stall_a_partition():
    assert Result("diagnostics", "required", 1, 1).status == "WARN"
    assert Result("events", "reconciliation", 1, 1).status == "FAIL"


def test_malformed_policy(monkeypatch):
    monkeypatch.setitem(CONFIG["policy"], "schema", ["unknown", 150])
    with pytest.raises(ValueError):
        Result("trips", "schema", 1, 1).record("run")


def test_leap_day_and_source_contracts():
    import gzip

    window = list(days(date(2024, 2, 28), date(2024, 3, 1)))
    assert len(window) == 2 and window[1].day == 29
    from pathlib import Path

    contracts = json.loads(Path("schemas/contracts.json").read_text())
    for name, payload in files(window[0], Settings()):
        row = json.loads(gzip.decompress(payload).splitlines()[0])
        assert set(row) == set(contracts[Path(name).name.split(".")[0]])


def test_undelivered_producer(monkeypatch):
    class Lost:
        def __init__(self, options):
            assert options["enable.idempotence"]

        def produce(self, topic, **kwargs):
            assert json.loads(kwargs["value"])["vehicle_id"] == kwargs["key"]

        def poll(self, _):
            return 0

        def flush(self, seconds):
            return 1

    monkeypatch.setattr(producer, "Producer", Lost)
    monkeypatch.setattr(producer.signal, "signal", lambda *_: None)
    with pytest.raises(RuntimeError, match="Undelivered"):
        producer.publish(Settings(rate=10000, corruption=0), 1, "lost")


def test_failure_metrics(monkeypatch):
    args = []

    class DB:
        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def execute(self, query, values):
            args.append(values)
            return self

        def fetchone(self):
            return (0.25,)

    monkeypatch.setattr(metrics, "connect", DB)
    with pytest.raises(ValueError, match="invalid"):
        with metrics.execution("batch", "window") as run:
            run.update(received=10, rejected=3)
            raise ValueError("invalid input")
    assert args[-1][0] == "FAILED" and args[-1][1] == 10 and args[-1][3] == 3
    assert "invalid input" in args[-1][-2] and args[-1][-1] == args[0][0]

import sys

import pytest

from benchmarks import scale
from scripts import fleet


def test_oracle_and_nearest_rank():
    assert scale.expected(10000) == [
        [group, 2500, 100 * sum(1 + i % 100 for i in range(group, 100, 4))] for group in range(4)
    ]
    assert scale.summary([3, 5, 4, 1, 2], 30000) == dict(median_s=3, p95_s=5, rows_s=10000)


def test_wrong_executor_count(monkeypatch):
    def response(port, path):
        if path.endswith("allexecutors"):
            return [{"id": "driver", "completedTasks": 5}, {"id": "0", "completedTasks": 12}]
        return {"attempts": [{"completed": True}]}

    monkeypatch.setattr(scale, "api", response)
    with pytest.raises(ValueError, match="executing JVMs"):
        scale.history("example", 2)


def test_worker_limits(monkeypatch):
    with pytest.raises(SystemExit):
        fleet.cluster("0")
    monkeypatch.setattr(fleet, "available_workers", lambda: 0)
    with pytest.raises(SystemExit, match="idle"):
        fleet.run("distributed", "2026-01-05", "2026-01-06")
    monkeypatch.setattr(sys, "argv", ["scale", "--rows", "98"])
    with pytest.raises(SystemExit):
        scale.main()


def test_distributed_job_uses_available_cores(monkeypatch):
    calls = []
    monkeypatch.setattr(fleet, "dc", lambda *args: calls.append(args))
    monkeypatch.setattr(fleet, "available_workers", lambda: 2)
    fleet.run("distributed", "2026-01-05", "2026-01-06", "--replay")
    assert "SPARK_CORES=2" in calls[0]
    assert calls[0][-4:] == ("src.batch.job", "2026-01-05", "2026-01-06", "--replay")

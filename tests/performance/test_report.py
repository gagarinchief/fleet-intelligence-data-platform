import json
import os
from pathlib import Path


def test_measured_workload():
    report = json.loads(Path(os.getenv("BENCH_REPORT", "benchmarks/small.json")).read_text())
    assert report["bucket_bytes"] > 0 and report["resource_samples"]
    by_kind = {r["pipeline"]: r for r in report["metrics"]}
    for kind in ("stream", "batch"):
        r = by_kind[kind]
        assert r["received"] == r["processed"] + r["duplicates"] + r["rejected"]
        assert 0 < r["quality_seconds"] <= r["seconds"]
        assert abs(r["received"] / r["seconds"] - r["rows_per_second"]) < 0.01
    assert by_kind["stream"]["received"] >= report["profile"]["events"]
    assert by_kind["batch"]["received"] >= report["profile"]["vehicles"] * report["profile"]["days"]

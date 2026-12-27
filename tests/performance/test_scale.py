import json
from pathlib import Path

from benchmarks.scale import expected, summary


def test_scaling_evidence():
    report = json.loads(Path("benchmarks/scale.json").read_text())
    rows = report["rows"]
    assert rows == 3000000 and report["repeat"] >= 5
    assert set(report["runs"]) == {"local", "workers-1", "workers-2", "workers-3"}
    for label, run in report["runs"].items():
        local = label == "local"
        assert run["cores"] == (3 if local else int(label[-1]))
        assert len(run["executors"]) == (1 if local else run["cores"])
        assert all(e["completedTasks"] > 0 and not e["failedTasks"] for e in run["executors"])
        assert set(run["tests"]) == {"merge", "merge_fixed", "broadcast"}
        assert run["plans_verified"] == dict.fromkeys(run["tests"], report["repeat"] + 1)
        for case in run["tests"].values():
            assert case["groups"] == expected(rows)
            samples = case["seconds"]
            assert len(samples) == report["repeat"] and min(samples) > 0
            assert summary(samples, rows).items() <= case.items()

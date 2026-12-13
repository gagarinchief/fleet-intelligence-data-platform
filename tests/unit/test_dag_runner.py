from unittest.mock import MagicMock

import pytest

from scripts import fleet


@pytest.mark.parametrize("final", ["state=failed,", "state=running,", ""])
def test_failed_or_unconfirmed_dag_with_zero_exit(monkeypatch, final):
    child = MagicMock()
    child.wait.return_value = 0
    child.stdout = [
        "DagRun Finished: dag_id=other, state=success,",
        "Task state=success,",
        f"DagRun Finished: dag_id=fleet_daily, {final}",
    ]
    monkeypatch.setattr(fleet.subprocess, "Popen", MagicMock(return_value=child))
    child.__enter__.return_value = child
    with pytest.raises(RuntimeError, match="No successful"):
        fleet.run("dag", "2026-01-15")


def test_audit_success(monkeypatch):
    child = MagicMock()
    child.wait.return_value = 0
    child.stdout = [
        "DagRun Finished: dag_id=fleet_quality_audit, execution_date=..., state=success,"
    ]
    child.__enter__.return_value = child
    monkeypatch.setattr(fleet.subprocess, "Popen", MagicMock(return_value=child))
    fleet.run("audit", "2026-01-21")

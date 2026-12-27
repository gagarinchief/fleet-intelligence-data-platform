from subprocess import CompletedProcess

import pytest

from scripts import failure_lab, mart_drills


@pytest.mark.parametrize(
    "code,message", [(0, "OperationalError"), (1, "unrelated"), (125, "OperationalError")]
)
def test_failure_requires_specific_application_error(code, message):
    with pytest.raises(RuntimeError, match="Expected"):
        failure_lab.require_failure(CompletedProcess([], code, message), "OperationalError")


def test_drills_refuse_default_environment(monkeypatch):
    monkeypatch.delenv("FLEET_TEST_STACK", raising=False)
    with pytest.raises(RuntimeError, match="failures"):
        mart_drills.main()


def test_cleanup_targets_only_the_generated_stack(monkeypatch, tmp_path):
    commands = []

    def command(args, **kwargs):
        commands.append(args)
        return CompletedProcess(args, 1 if "up" in args else 0, "startup failed")

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(failure_lab.subprocess, "run", command)
    with pytest.raises(RuntimeError, match="startup failed"):
        failure_lab.run()
    start, cleanup = commands
    assert start[:3] == ["docker", "compose", "-p"]
    assert start[3].startswith("fleet-fault-")
    assert cleanup == start[:4] + ["--profile", "*", "down", "-v"]

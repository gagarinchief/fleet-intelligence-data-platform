"""Exercise the actual local services from the host, with no simulated offsets or marts."""

import subprocess
import time
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from scripts.fleet import dc, drain, job, quiet


def scalar(query):
    return subprocess.check_output(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "postgres",
            "psql",
            "-XAt",
            "-U",
            "fleet",
            "-d",
            "fleet",
            "-c",
            query,
        ],
        text=True,
    ).strip()


def wait_until(predicate):
    for _ in range(90):
        if predicate():
            return
        time.sleep(2)
    dc("logs", "--tail", "35", "stream")
    pytest.fail("No streaming progress in 180 seconds")


def test_abrupt_restart_and_late_event():
    quiet()
    drain()
    before = int(scalar("select coalesce(sum(events),0) from event_window"))
    original = int(scalar("select count(*) from quarantine"))
    run = uuid4().hex
    job("src.ingestion.producer", "--scenario", "--run", run)
    dc("up", "-d", "--no-deps", "stream")
    try:
        wait_until(
            lambda: int(scalar("select coalesce(sum(events),0) from event_window")) == before + 12
        )
        latest = " from pipeline_run where pipeline='stream' and status='SUCCESS' order by started desc limit 1"
        assert scalar("select received,rejected,duplicates,written,late" + latest) == "19|5|1|13|1"
        assert int(scalar("select count(*) from quarantine")) == original + 5
        epoch = int(scalar("select window_id" + latest))
        dc("kill", "-s", "SIGKILL", "stream")
        job("src.ingestion.producer", "--scenario", "--run", uuid4().hex)
        dc("up", "-d", "--no-deps", "stream")
        wait_until(
            lambda: int(scalar("select coalesce(sum(events),0) from event_window")) == before + 24
        )
        assert int(scalar("select window_id" + latest)) > epoch
        assert scalar("select received,rejected,duplicates,written,late" + latest) == "19|5|1|13|1"
    finally:
        quiet()
    job("pytest", "-p", "no:cacheprovider", "tests/e2e/lake_assertions.py", "-q")


def test_transactional_replay_and_kpis():
    now = datetime.now(UTC).date()
    dates = [str(now), str(now + timedelta(days=1))]
    job("src.generators.landing", *dates)
    job("src.batch.job", *dates)
    fingerprint = f"""select count(*),sum(trips),round(sum(miles)::numeric,2),sum(cost),
        count(*) filter(where trips>0) from fleet_daily where day='{now}'"""
    initial = scalar(fingerprint)
    assert int(initial.split("|")[0]) > 0
    with pytest.raises(subprocess.CalledProcessError):
        job("src.batch.job", *dates, "--inject", "--replay")
    assert "Injected failure" in scalar(
        "select error from pipeline_run where pipeline='batch' order by started desc limit 1"
    )
    assert scalar(fingerprint) == initial
    job("src.batch.job", *dates, "--replay")
    assert scalar(fingerprint) == initial
    assert scalar(f"""select count(*) from fact_trip where day='{now}'""") == initial.split("|")[1]
    assert (
        scalar(f"""select count(distinct vehicle_id) from fact_trip where day='{now}'""")
        == initial.split("|")[4]
    )
    assert (
        scalar("select count(*) from dataset_health where mean_publish_to_check_s is not null")
        == "2"
    )
    assert scalar(f"""select count(*) from fact_diagnostic_event where day='{now}'""") != "0"
    assert scalar(
        f"""select sum(late) from fact_vehicle_telemetry_daily where day='{now}'"""
    ) not in ("0", "")
    job("src.warehouse.verify", *dates)

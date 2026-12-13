"""Exercise real programs under coverage.py in one throwaway Spark container."""

import os
import subprocess
import sys
from pathlib import Path

from src.warehouse.db import connect

OUT = Path("/tmp/measurements")


def run(*args, expected_failure=False):
    command = [sys.executable, "-m", "coverage", *args]
    p = subprocess.run(command)
    if expected_failure:
        assert p.returncode == 1
    else:
        p.check_returncode()


def measure(module, *args, **kwargs):
    run(
        "run",
        "--parallel-mode",
        "--source=src,dashboard.kpi" if module == "pytest" else "--source=src",
        "-m",
        module,
        *args,
        **kwargs,
    )


def main():
    if os.getenv("FLEET_TEST_STACK") != "isolated":
        raise RuntimeError("Run via fleet.py coverage on a fresh isolated project")
    OUT.mkdir()
    os.environ["COVERAGE_FILE"] = str(OUT / ".coverage")
    os.environ["PYTHONDONTWRITEBYTECODE"] = "1"
    dates = ["2026-01-05", "2026-01-19"]
    measure("src.initialize")
    measure("src.generators.landing", *dates, "--sample")
    measure("src.ingestion.producer", "--scenario", "--run", "coverage")
    measure(
        "pytest",
        "-p",
        "no:cacheprovider",
        "tests/unit",
        "tests/integration",
        "--junitxml=" + str(OUT / "combined.xml"),
        "-q",
    )
    measure("src.streaming.job", "--once")
    with connect() as db:
        origin = db.execute(
            """select origin from quarantine where payload like '%"event_id":"coverage-3"%'"""
        ).fetchone()[0]
    measure("src.data_quality.repair", origin, "config/fix-speed.json")
    measure("src.streaming.job", "--once")
    measure("src.batch.job", *dates)
    measure("src.batch.job", *dates, "--replay", "--inject", expected_failure=True)
    with connect() as db:
        assert (
            "Injected failure"
            in db.execute(
                "select error from pipeline_run where status='FAILED' order by started desc limit 1"
            ).fetchone()[0]
        )
        assert (
            db.execute("select count(*) from quarantine where resolved_at is not null").fetchone()[
                0
            ]
            == 1
        )
        assert (
            db.execute("select count(*) from lineage_event where event_type='FAIL'").fetchone()[0]
            == 1
        )
    measure("src.warehouse.verify", *dates)
    subprocess.run([sys.executable, "-m", "scripts.dbt_fleet"], check=True)
    measure("src.cloud.export")
    # Start capture before mutating the disposable source to avoid a snapshot race.
    worker = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "coverage",
            "run",
            "--parallel-mode",
            "--source=src",
            "-m",
            "src.cdc.orders",
            "follow",
        ]
    )
    try:
        measure("src.cdc.orders", "demo")
    finally:
        worker.terminate()
        worker.wait(timeout=30)
    assert worker.returncode == 0
    run("combine", str(OUT))
    run("xml", "-o", str(OUT / "coverage.xml"))
    run("json", "-o", str(OUT / "coverage.json"))
    run("report", "--show-missing", "--fail-under=85")


if __name__ == "__main__":
    main()

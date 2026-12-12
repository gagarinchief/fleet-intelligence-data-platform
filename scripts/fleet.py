"""Portable launcher for the isolated local Compose project. Python 3.11+."""

import os
import secrets
import subprocess
import sys
import webbrowser
from datetime import UTC, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SAMPLE = ["2026-01-05", "2026-01-19"]


def init():
    if not Path(".env").exists():
        lines = Path(".env.example").read_text().splitlines()
        Path(".env").write_text(
            "\n".join(
                line + secrets.token_hex(18) if line.endswith("PASSWORD=") else line
                for line in lines
            )
            + "\n"
        )
    for line in Path(".env").read_text().splitlines():
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            os.environ.setdefault(key, value)


def dc(*args):
    subprocess.run(["docker", "compose", *args], check=True)


def job(module, *args, service="spark"):
    dc("run", "--rm", "--no-deps", service, "python", "-m", module, *args)


def up():
    dc("build", "init", "minio", "dashboard")
    dc("up", "-d", "--wait", "postgres", "minio", "kafka")
    dc("run", "--rm", "--no-deps", "init")
    dc("up", "-d", "--wait", "--no-deps", "dashboard")


def sample():
    if int(os.environ["FLEET_SIZE"]) != 120:
        raise SystemExit(
            "The checked-in sample is for 120 vehicles. Use generate and batch for a custom size."
        )
    job("src.generators.landing", *SAMPLE, "--sample")
    job("src.batch.job", *SAMPLE)


def quiet():
    dc("stop", "producer", "stream")


def drain():
    job("src.streaming.job", "--once", service="stream")


def air():
    dc("run", "--rm", "--no-deps", "airflow-init")
    dc("up", "-d", "--no-deps", "--wait", "scheduler", "airflow")


def run(action, *args):
    today = datetime.now(UTC).date()
    current = [str(today), str(today + timedelta(days=1))]
    match action:
        case "init":
            dc("--profile", "*", "config", "-q")
        case "up":
            up()
        case "sample":
            sample()
        case "demo":
            up()
            quiet()
            sample()
            run("incident")
            run("dashboard")
        case "generate":
            job("src.generators.landing", *args)
        case "batch":
            job("src.batch.job", *args)
        case "stream":
            dc("up", "-d", "--no-deps", "stream", "producer")
        case "pause":
            quiet()
        case "incident":
            quiet()
            job("src.ingestion.producer", "--scenario")
            drain()
            job("src.generators.landing", *current)
            job("src.batch.job", *current)
        case "repair":
            quiet()
            job("src.data_quality.repair", *args)
            drain()
        case "airflow":
            air()
        case "dag":
            dc(
                "run",
                "--rm",
                "--no-deps",
                "scheduler",
                "airflow",
                "dags",
                "test",
                "fleet_daily",
                *(args or [str(today)]),
            )
        case "test":
            Path("reports").mkdir(exist_ok=True)
            subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "pytest",
                    "tests/unit",
                    "--cov=src",
                    "--cov=dashboard.kpi",
                    "--cov-report=term-missing",
                    "--cov-report=xml:reports/coverage.xml",
                    "--junitxml=reports/unit.xml",
                ],
                check=True,
            )
        case "integration":
            quiet()
            job("src.generators.landing", *SAMPLE, "--sample")
            job("src.ingestion.producer", "--scenario")
            job("pytest", "-p", "no:cacheprovider", "tests/integration", "-q")
        case "recover":
            quiet()
            job("src.generators.landing", *current)
            job("src.batch.job", *current)
            subprocess.run(
                [sys.executable, "-m", "pytest", "-s", "tests/e2e", "--junitxml=reports/e2e.xml"],
                check=True,
            )
        case "inspect":
            job("scripts.inspect_fleet")
        case "interview":
            run("demo")
            run("inspect")
            run("test")
            air()
            run("dag")
            run("recover")
            run("inspect")
        case "benchmark":
            subprocess.run([sys.executable, "benchmarks/run.py", *args], check=True)
        case "dashboard":
            url = "http://localhost:" + os.environ["UI_PORT"]
            print(url)
            webbrowser.open(url)
        case "stop":
            dc("--profile", "*", "stop")
        case "reset" if args == ("--delete-volumes",):
            dc("--profile", "*", "down", "-v")
        case _:
            raise SystemExit(
                "Use init | up | sample | demo | generate START END | batch START END [--replay] | stream | pause | incident | repair ORIGIN FILE | airflow | dag [DATE] | test | integration | recover | interview | benchmark PROFILE | inspect | dashboard | stop | reset --delete-volumes"
            )


if __name__ == "__main__":
    os.chdir(ROOT)
    init()
    run(*(sys.argv[1:] or ["help"]))

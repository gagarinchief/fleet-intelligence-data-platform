"""Portable launcher for the isolated local Compose project. Python 3.11+."""

import json
import os
import secrets
import subprocess
import sys
import time
import webbrowser
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.request import urlopen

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
    # Upgrade existing checkouts without rotating credentials for existing volumes.
    keys = {line.partition("=")[0] for line in Path(".env").read_text().splitlines()}
    with Path(".env").open("a") as out:
        for key in ("GRAFANA_PASSWORD", "CDC_PASSWORD"):
            if key not in keys:
                out.write(f"\n{key}={secrets.token_hex(18)}\n")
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
    job("scripts.dbt_fleet", *SAMPLE)


def quiet():
    dc("stop", "producer", "stream")


def drain():
    job("src.streaming.job", "--once", service="stream")


def air():
    dc("run", "--rm", "--no-deps", "airflow-init")
    dc("up", "-d", "--no-deps", "--wait", "scheduler", "airflow")


def test_dag(dag, logical_date):
    # Airflow 2.10 can return zero after a failed task. Require its final run state.
    command = [
        "docker",
        "compose",
        "run",
        "--rm",
        "--no-deps",
        "scheduler",
        "airflow",
        "dags",
        "test",
        dag,
        logical_date,
    ]
    success = False
    with subprocess.Popen(
        command,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
    ) as process:
        for line in process.stdout:
            print(line, end="", flush=True)
            if f"DagRun Finished: dag_id={dag}," in line:
                success = "state=success," in line
        if process.wait():
            raise subprocess.CalledProcessError(process.returncode, command)
    if not success:
        raise RuntimeError(f"No successful Airflow run recorded for {dag} on {logical_date}")


def available_workers():
    port = os.getenv("SPARK_MASTER_PORT", "18081")
    with urlopen(f"http://127.0.0.1:{port}/json/", timeout=5) as response:
        state = json.load(response)
    return sum(w["state"] == "ALIVE" and w["coresused"] == 0 for w in state["workers"])


def cluster(count="3"):
    if count not in ("1", "2", "3"):
        raise SystemExit("Choose 1, 2 or 3 workers")
    dc("run", "--rm", "--no-deps", "permissions")
    dc(
        "up",
        "-d",
        "--wait",
        "--scale",
        f"spark-worker={count}",
        "spark-master",
        "spark-worker",
        "spark-history",
    )
    for _ in range(30):
        if available_workers() == int(count):
            print(f"{count} idle workers registered")
            return
        time.sleep(1)
    raise RuntimeError("Workers did not register or are busy")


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
            job("scripts.dbt_fleet", *current)
        case "repair":
            quiet()
            job("src.data_quality.repair", *args)
            drain()
        case "failures":
            subprocess.run([sys.executable, "-m", "scripts.failure_lab"], check=True)
        case "coverage":
            subprocess.run([sys.executable, "-m", "scripts.coverage_host"], check=True)
        case "dbt":
            job("scripts.dbt_fleet", *args)
        case "metrics":
            dc("up", "-d", "--wait", "--no-deps", "exporter", "prometheus", "grafana")
        case "cdc":
            dc("up", "-d", "--no-deps", "--wait", "orders", "registry", "connect")
            dc("up", "-d", "--no-deps", "cdc")
        case "cdc-demo":
            run("cdc")
            dc("exec", "-T", "cdc", "python", "-m", "src.cdc.orders", "demo")
        case "lineage":
            job("src.observability.lineage")
        case "cloud-local":
            job("cloud.local")
        case "cloud-aws":
            subprocess.run([sys.executable, "-m", "cloud.pipeline", *args], check=True)
        case "export":
            job("src.cloud.export")
        case "aws" if args == ("--publish",):
            required = [
                "AWS_ACCESS_KEY_ID",
                "AWS_SECRET_ACCESS_KEY",
                "AWS_DEFAULT_REGION",
                "FLEET_AWS_BUCKET",
            ]
            if missing := [key for key in required if not os.getenv(key)]:
                raise SystemExit("Missing AWS variables: " + ", ".join(missing))
            dc(
                "run",
                "--rm",
                "--no-deps",
                *[v for key in [*required, "AWS_SESSION_TOKEN"] for v in ("-e", key)],
                "spark",
                "python",
                "-m",
                "src.cloud.export",
                "--aws",
            )
        case "airflow":
            air()
        case "dag" | "backfill" | "audit":
            test_dag(
                {
                    "dag": "fleet_daily",
                    "backfill": "fleet_backfill",
                    "audit": "fleet_quality_audit",
                }[action],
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
            job("scripts.dbt_fleet")
        case "inspect":
            job("scripts.inspect_fleet")
        case "interview":
            run("demo")
            run("inspect")
            run("test")
            run("cdc-demo")
            run("metrics")
            run("export")
            air()
            run("dag")
            run("recover")
            run("inspect")
        case "cluster":
            cluster(*args)
        case "cluster-stop":
            dc("stop", "spark-worker", "spark-master", "spark-history")
        case "distributed":
            workers = available_workers()
            if not workers:
                raise SystemExit("No idle Spark workers")
            dc(
                "run",
                "--rm",
                "--no-deps",
                "-e",
                f"SPARK_CORES={workers}",
                "spark-driver",
                "python",
                "-m",
                "src.batch.job",
                *args,
            )
        case "scale":
            subprocess.run([sys.executable, "benchmarks/scale.py", *args], check=True)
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
                "Use init | up | cluster [1-3] | cluster-stop | distributed START END [--replay] | scale [--help] | dbt | metrics | cdc | cdc-demo | lineage | cloud-local | cloud-aws --execute --account ID | export | aws --publish | coverage | failures | backfill | audit | sample | demo | generate START END | batch START END [--replay] | stream | pause | incident | repair ORIGIN FILE | airflow | dag [DATE] | test | integration | recover | interview | benchmark PROFILE | inspect | dashboard | stop | reset --delete-volumes"
            )


if __name__ == "__main__":
    os.chdir(ROOT)
    init()
    run(*(sys.argv[1:] or ["help"]))

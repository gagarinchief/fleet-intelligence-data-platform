"""Exercise real dependency outages only in a new disposable Compose project."""

import json
import os
import subprocess
import time
from pathlib import Path
from uuid import uuid4

WINDOW = ("2026-01-05", "2026-01-19")
SCENARIOS = {
    "postgres": (("src.warehouse.verify", *WINDOW), "OperationalError"),
    "minio": (("scripts.landing_check", *WINDOW), "MaxRetryError"),
    "kafka": (("src.ingestion.producer", "--count", "1", "--run", "recovery"), "Undelivered"),
}


def require_failure(result, marker):
    if result.returncode != 1 or marker not in result.stdout:
        raise RuntimeError(f"Expected {marker}, exit={result.returncode}: {result.stdout[-900:]}")


def run():
    project = "fleet-fault-" + uuid4().hex[:16]
    env = {**os.environ, "MINIO_PORT": "0", "FLEET_SIZE": "120", "SEED": "41"}
    report = {}
    path = Path("reports/failures.json")
    path.parent.mkdir(exist_ok=True)

    def dc(*args, expected=None):
        result = subprocess.run(
            ["docker", "compose", "-p", project, *args],
            env=env,
            text=True,
            encoding="utf-8",
            errors="replace",
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            timeout=600,
        )
        if expected:
            require_failure(result, expected)
        elif result.returncode:
            raise RuntimeError(result.stdout[-2000:])
        return result.stdout.strip()

    def job(*args, expected=None):
        return dc(
            "run",
            "--rm",
            "--no-deps",
            "-e",
            "DB_ATTEMPTS=1",
            "-e",
            "FLEET_TEST_STACK=isolated",
            "spark",
            "python",
            "-m",
            *args,
            expected=expected,
        )

    def fingerprint():
        return dc(
            "exec",
            "-T",
            "postgres",
            "psql",
            "-XAt",
            "-U",
            "fleet",
            "-d",
            "fleet",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            """select count(*),sum(trips),sum(cost),md5(string_agg(row_to_json(f)::text,',' order by day,vehicle_id)) from fleet_daily f""",
        )

    try:
        dc("up", "-d", "--wait", "postgres", "minio", "kafka")
        job("src.initialize")
        job("src.generators.landing", *WINDOW, "--sample")
        job("src.batch.job", *WINDOW)
        job("scripts.dbt_fleet")
        baseline = fingerprint()
        if not baseline.startswith("1680|1266|"):
            raise RuntimeError("Unexpected baseline")
        for service, (probe, marker) in SCENARIOS.items():
            print("Stopping", service, flush=True)
            dc("stop", service)
            start = time.monotonic()
            job(*probe, expected=marker)
            detected = time.monotonic()
            dc("up", "-d", "--no-deps", "--wait", service)
            job(*probe)
            if baseline != fingerprint():
                raise RuntimeError("Warehouse changed after " + service)
            report[service] = {
                "detected_s": round(detected - start, 3),
                "recovery_s": round(time.monotonic() - detected, 3),
                "error": marker,
                "warehouse_unchanged": True,
            }
            print(service, report[service], flush=True)
        output = job("scripts.mart_drills")
        report.update(json.loads(output.splitlines()[-1]))
        if baseline != fingerprint():
            raise RuntimeError("Fixture restoration failed")
        job("src.warehouse.verify", *WINDOW)
        path.write_text(json.dumps(report, indent=2) + "\n")
        print(path)
    finally:
        dc("--profile", "*", "down", "-v")


if __name__ == "__main__":
    run()

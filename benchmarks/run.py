"""Time a finite workload in an isolated Compose project. Keep volumes for inspection."""

import argparse
import json
import os
import platform
import subprocess
import threading
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4


def benchmark(name):
    config = json.loads(Path("benchmarks/profiles.json").read_text())[name]
    project = "fleet-bench-" + name
    env = dict(
        os.environ,
        FLEET_SIZE=str(config["vehicles"]),
        EVENT_RATE=str(config["rate"]),
        MINIO_PORT="29001",
    )

    def compose(*args, capture=False):
        result = subprocess.run(
            ["docker", "compose", "-p", project, *args],
            check=True,
            text=True,
            env=env,
            stdout=subprocess.PIPE if capture else None,
        )
        return result.stdout

    def job(service, *args, capture=False):
        return compose("run", "--rm", "--no-deps", service, "python", *args, capture=capture)

    done = threading.Event()
    usage = []

    def monitor():
        while not done.is_set():
            # Include transient Spark containers in addition to the persistent data services.
            ids = subprocess.check_output(
                ["docker", "ps", "-q", "--filter", "label=com.docker.compose.project=" + project],
                text=True,
            ).split()
            if ids:
                res = subprocess.run(
                    ["docker", "stats", "--no-stream", "--format", "{{json .}}", *ids],
                    text=True,
                    capture_output=True,
                )
                for line in res.stdout.splitlines():
                    r = json.loads(line)
                    usage.append((r["Name"], r["CPUPerc"], r["MemUsage"]))
            done.wait(1)

    if subprocess.check_output(
        ["docker", "volume", "ls", "-q", "--filter", "label=com.docker.compose.project=" + project]
    ).strip():
        project += "-" + uuid4().hex[:8]
    print(f"Using isolated Compose project {project}", flush=True)
    compose("up", "-d", "--wait", "postgres", "kafka", "minio")
    compose("run", "--rm", "--no-deps", "init")
    watcher = threading.Thread(target=monitor, daemon=True)
    watcher.start()
    try:
        now = datetime.now(UTC)
        dates = [str(now.date() + timedelta(days=n)) for n in (1 - config["days"], 1)]
        job("spark", "-m", "src.generators.landing", *dates)
        start = time.monotonic()
        job(
            "spark",
            "-m",
            "src.ingestion.producer",
            "--run",
            uuid4().hex,
            "--count",
            str(config["events"]),
        )
        job("stream", "-m", "src.streaming.job", "--once")
        elapsed = time.monotonic() - start
        job("spark", "-m", "src.batch.job", *dates)
        report = json.loads(
            job("spark", "benchmarks/measure.py", capture=True).strip().splitlines()[-1]
        )
        report.update(
            project=project,
            profile=config,
            started=now.isoformat(),
            host=platform.platform(),
            cpu=platform.processor(),
            docker=subprocess.check_output(
                [
                    "docker",
                    "info",
                    "--format",
                    "{{.ServerVersion}} / {{.NCPU}} CPUs / {{.MemTotal}} bytes",
                ],
                text=True,
            ).strip(),
            producer_to_window_exit_seconds=elapsed,
            resource_samples=usage,
        )
        Path("reports").mkdir(exist_ok=True)
        Path(f"reports/{name}.json").write_text(json.dumps(report, indent=2))
        print({k: v for k, v in report.items() if k != "resource_samples"})
    finally:
        done.set()
        watcher.join(10)
        compose("stop")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("profile", choices=["small", "medium", "large"])
    benchmark(parser.parse_args().profile)

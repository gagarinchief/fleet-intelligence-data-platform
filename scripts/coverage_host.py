"""Create an isolated stack, then copy reports and dispose only this invocation's fixtures."""

import os
import subprocess
from pathlib import Path
from uuid import uuid4


def run():
    name = "fleet-test-" + uuid4().hex[:12]
    job = name + "-measure"
    env = {**os.environ, "MINIO_PORT": "29008", "FLEET_SIZE": "120", "SEED": "41"}

    def dc(*args, check=True):
        subprocess.run(["docker", "compose", "-p", name, *args], env=env, check=check)

    try:
        dc("up", "-d", "--wait", "postgres", "minio", "kafka")
        dc("up", "-d", "--no-deps", "--wait", "orders", "registry", "connect")
        dc(
            "run",
            "--no-deps",
            "--name",
            job,
            "-e",
            "FLEET_TEST_STACK=isolated",
            "-e",
            "CDC_PASSWORD",
            "stream",
            "python",
            "-m",
            "scripts.coverage_suite",
        )
        folder = Path("reports") / "docker"
        folder.mkdir(parents=True, exist_ok=True)
        subprocess.run(["docker", "cp", job + ":/tmp/measurements/.", str(folder)], check=True)
    finally:
        subprocess.run(["docker", "rm", job], check=False)
        dc("--profile", "*", "down", "-v", check=False)


if __name__ == "__main__":
    run()

"""Use a separate dbt interpreter to keep Airflow's dependency set intact."""

import argparse
import json
import os
import subprocess
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory


def build(start=None, end=None, action="build"):
    if (start is None) != (end is None) or (start is not None and start >= end):
        raise ValueError("Provide a non-empty closed-open date range")
    variables = {"start": str(start), "end": str(end)} if start else {}
    args = {"build": ["build"], "freshness": ["source", "freshness"], "docs": ["docs", "generate"]}[
        action
    ]
    with TemporaryDirectory() as tmp:
        target = Path(tmp) / "artifacts"
        env = {
            **os.environ,
            "DBT_TARGET_PATH": str(target),
            "DBT_LOG_PATH": tmp,
            "DBT_PROFILES_DIR": "/app/analytics",
        }
        env.pop("PYTHONPATH", None)
        subprocess.run(
            ["/home/airflow/dbt/bin/dbt", *args, "--vars", json.dumps(variables)],
            env=env,
            cwd="/app/analytics",
            check=True,
        )
        if action == "docs":
            from src.initialize import storage

            for name in ("manifest.json", "catalog.json", "index.html"):
                storage().fput_object("fleet", "metadata/dbt/" + name, str(target / name))


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("start", nargs="?", type=date.fromisoformat)
    p.add_argument("end", nargs="?", type=date.fromisoformat)
    p.add_argument("--action", choices=["build", "freshness", "docs"], default="build")
    build(**vars(p.parse_args()))

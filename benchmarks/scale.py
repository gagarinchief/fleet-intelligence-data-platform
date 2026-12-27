"""Run sequential applications against one fixed-size Standalone cluster."""

import argparse
import json
import math
import os
import statistics
import subprocess
import time
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen


def api(port, path):
    with urlopen(f"http://127.0.0.1:{port}/{path}", timeout=10) as response:
        return json.load(response)


def expected(rows):
    # The trip mileage repeats every 100 rows. Each cycle includes all four groups.
    return [[g, rows // 4, rows // 100 * sum(range(g + 1, 101, 4))] for g in range(4)]


def summary(times, rows):
    median = statistics.median(times)
    return dict(
        median_s=median,
        p95_s=sorted(times)[math.ceil(len(times) * 0.95) - 1],
        rows_s=round(rows / median),
    )


def history(app, workers):
    port = os.getenv("SPARK_HISTORY_PORT", "18082")
    path = "api/v1/applications/" + app
    for _ in range(40):
        try:
            if api(port, path)["attempts"][0]["completed"]:
                executors = api(port, path + "/allexecutors")
                active = [
                    e
                    for e in executors
                    if e["completedTasks"] and (not workers or e["id"] != "driver")
                ]
                if len(active) != max(1, workers):
                    raise ValueError(f"{app}: unexpected number of executing JVMs: {len(active)}")
                return [
                    {
                        k: e[k]
                        for k in (
                            "id",
                            "completedTasks",
                            "failedTasks",
                            "totalShuffleRead",
                            "totalShuffleWrite",
                            "totalGCTime",
                        )
                    }
                    for e in sorted(active, key=lambda e: e["id"])
                ]
        except URLError:
            pass
        time.sleep(2)
    raise TimeoutError("History Server did not index " + app)


def check_plans(app, count):
    port = os.getenv("SPARK_HISTORY_PORT", "18082")
    sql = api(port, f"api/v1/applications/{app}/sql?length={count * 3}")
    plans = [query["planDescription"] for query in sql]
    observed = {}
    for name, operator, adaptive in [
        ("merge", "SortMergeJoin", True),
        ("broadcast", "BroadcastHashJoin", True),
        ("merge_fixed", "SortMergeJoin", False),
    ]:
        observed[name] = sum(
            operator in plan and ("AdaptiveSparkPlan" in plan) == adaptive for plan in plans
        )
    if len(plans) != count * 3 or set(observed.values()) != {count}:
        raise ValueError(f"{app}: unexpected physical plans {observed}")
    return observed


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=3000000)
    parser.add_argument("--repeat", type=int, default=5)
    parser.add_argument("--workers", type=int, choices=[1, 2, 3], default=3)
    args = parser.parse_args()
    if args.rows < 10000 or args.rows % 10000 or not 1 <= args.repeat <= 100:
        parser.error("Use a positive multiple of 10000 rows and 1 to 100 repetitions")
    port = os.getenv("SPARK_MASTER_PORT", "18081")
    state = api(port, "json/")
    if state["coresused"] or state["cores"] < args.workers:
        raise RuntimeError("Start an idle cluster with sufficient workers")
    report = {"rows": args.rows, "repeat": args.repeat, "warmups": 1, "runs": {}}
    for workers in range(args.workers + 1):
        label = f"workers-{workers}" if workers else "local"
        print(label, flush=True)
        args_dc = [
            "docker",
            "compose",
            "run",
            "--rm",
            "--no-deps",
            "-e",
            f"SPARK_CORES={workers or args.workers}",
        ]
        if not workers:
            args_dc += ["-e", "FLEET_MASTER=", "-e", "SPARK_LOCAL_IP=127.0.0.1"]
        out = subprocess.check_output(
            [
                *args_dc,
                "spark-driver",
                "python",
                "-m",
                "scripts.spark_trial",
                label,
                str(args.rows),
                str(args.repeat),
            ],
            text=True,
            timeout=900,
        )
        run = json.loads(
            next(
                line.split("=", 1)[1]
                for line in out.splitlines()
                if line.startswith("FLEET_RESULT=")
            )
        )
        run["cores"] = workers or args.workers
        run["executors"] = history(run["app"], workers)
        run["plans_verified"] = check_plans(run["app"], args.repeat + 1)
        for name, data in run["tests"].items():
            if data["groups"] != expected(args.rows):
                raise ValueError(f"{label} {name} mismatch")
            data.update(summary(data["seconds"], args.rows))
            print(name, data["median_s"], flush=True)
        report["runs"][label] = run
    path = Path("reports/scale.json")
    path.parent.mkdir(exist_ok=True)
    path.write_text(json.dumps(report, indent=2) + "\n")
    print(path)


if __name__ == "__main__":
    main()

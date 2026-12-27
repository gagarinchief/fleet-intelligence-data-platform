"""Exercise late data and damaged inputs inside the disposable failure lab only."""

import io
import json
import os
import subprocess
import sys
import time
from datetime import date

from scripts.dbt_fleet import build
from scripts.landing_check import validate
from src.initialize import storage
from src.warehouse.db import connect


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def truncated():
    client = storage()
    key = "landing/2026-01-05/trips.json.gz"
    obj = client.get_object("fleet", key)
    try:
        original = obj.read()
    finally:
        obj.close()
        obj.release_conn()
    dates = (date(2026, 1, 5), date(2026, 1, 6))
    client.put_object("fleet", key, io.BytesIO(original[:8]), 8)
    start = time.monotonic()
    try:
        validate(client, *dates)
    except ValueError as exc:
        require("Truncated" in str(exc), "Wrong manifest failure")
    else:
        raise RuntimeError("Manifest accepted truncated object")
    finally:
        client.put_object("fleet", key, io.BytesIO(original), len(original))
    validate(client, *dates)
    return {
        "repair_and_check_s": round(time.monotonic() - start, 3),
        "restored_bytes": len(original),
    }


def correction():
    def read():
        with connect() as db:
            return db.execute("""select day, fleet_group,service_cost from analytics.fleet_cost_30d
                order by day,fleet_group""").fetchall()

    baseline = read()
    with connect() as db:
        day, vehicle, group = db.execute("""select day,vehicle_id,fleet_group from fleet_daily
            where day='2026-01-06' order by vehicle_id limit 1""").fetchone()

    def change(amount):
        with connect() as db:
            result = db.execute(
                "update fact_vehicle_day set cost=cost+%s where day=%s and vehicle_id=%s",
                (amount, day, vehicle),
            )
            require(result.rowcount == 1, "Missing correction fixture")

    change(10)
    dates = (day, date(2026, 1, 7))
    try:
        wrong = subprocess.run(
            [sys.executable, "-m", "scripts.dbt_fleet", "2026-01-07", "2026-01-08"],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        require(
            wrong.returncode == 1 and "Failure in test reconcile_cost" in wrong.stdout,
            "Expected stale cost test failure: " + wrong.stdout[-700:],
        )
        start = time.monotonic()
        build(*dates)
        expected = [
            (d, g, value + (10 if g == group and 0 <= (d - day).days < 30 else 0))
            for d, g, value in baseline
        ]
        require(read() == expected and expected != baseline, "Rolling correction mismatch")
        elapsed = time.monotonic() - start
        build(*dates)
        require(read() == expected, "Repeated incremental build changed results")
    finally:
        change(-10)
        build(*dates)
    require(read() == baseline, "Baseline not restored")
    return {
        "wrong_window_rejected": True,
        "affected_rows": sum(a != b for a, b in zip(baseline, expected, strict=True)),
        "recovery_s": round(elapsed, 3),
        "idempotent": True,
    }


def main():
    require(os.getenv("FLEET_TEST_STACK") == "isolated", "Use fleet.py failures")
    print(json.dumps({"truncated_landing": truncated(), "late_correction": correction()}))


if __name__ == "__main__":
    main()

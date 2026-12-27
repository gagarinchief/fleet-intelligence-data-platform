"""Independent reference totals for the bundled gzip fixture."""

import gzip
import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path


def sample():
    files = sorted(Path("sample").glob("*/trips.json.gz"))
    if len(files) != 14:
        raise ValueError("Expected 14 sample files")
    totals = {}
    for path in files:
        with gzip.open(path, "rt") as lines:
            for line in lines:
                row = json.loads(line, parse_float=Decimal)
                day = (
                    datetime.fromisoformat(row["start_timestamp"])
                    .astimezone(UTC)
                    .date()
                    .isoformat()
                )
                values = totals.setdefault(day, [0, 0, 0])
                values[0] += 1
                values[1] += int(row["distance"] * 100)
                values[2] += row["idle_duration"]
    return files, [[day, *values] for day, values in sorted(totals.items())]


def query(run):
    if len(run) != 32 or any(c not in "0123456789abcdef" for c in run):
        raise ValueError("Invalid run ID")
    return f"""SELECT trip_day, trips, distance_hundredths, idle_minutes
        FROM emr_trip_day WHERE run_id='{run}' ORDER BY trip_day"""


def verify(expected, actual):
    if not expected or expected != actual:
        raise ValueError("Daily Parquet totals disagree with source")
    return {
        "days": len(actual),
        "trips": sum(r[1] for r in actual),
        "distance_hundredths": sum(r[2] for r in actual),
        "idle_minutes": sum(r[3] for r in actual),
    }

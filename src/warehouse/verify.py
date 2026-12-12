import sys
from datetime import date
from pathlib import Path

from src.generators.fleet import Settings
from src.warehouse.db import connect


def verify(start, end):
    with connect() as db:
        bad = db.execute(Path("sql/reconcile.sql").read_text(), (start, end)).fetchone()[0]
        n = db.execute(
            "select count(*) from fleet_daily where day>=%s and day<%s", (start, end)
        ).fetchone()[0]
        if bad or n != (end - start).days * Settings.env().size:
            raise ValueError(f"{bad} mismatches, {n} vehicle-days")
        print(f"Reconciled {n} vehicle-days")


if __name__ == "__main__":
    verify(*(date.fromisoformat(d) for d in sys.argv[1:]))

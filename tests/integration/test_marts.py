from datetime import date

import pytest

from src.batch.marts import materialize
from src.batch.source import ingest
from src.generators.fleet import Settings, batch
from src.generators.landing import days
from src.lake import session
from src.warehouse.db import connect


def test_trip_mart():
    spark = session("trip-mart")
    start, end = date(2026, 1, 5), date(2026, 1, 19)
    try:
        clean = ingest(spark, start, end)
        counts = materialize(clean, start, end)
        assert counts["fact_vehicle_day"] == 1680
        reference = [
            (name, row) for day in days(start, end) for name, row in batch(day, Settings())
        ]
        trips = [row for name, row in reference if name == "trips"]
        maintenance = [row for name, row in reference if name == "maintenance"]
        due = [row for row in maintenance if row["maintenance_type"] == "Preventive"]
        with connect() as db:
            total, active, mpg, compliance, hours, cost = db.execute(
                """select count(*),count(*) filter(where trips>0),
                sum(miles)/sum(gallons),sum(on_time)::float/sum(due),avg(downtime),sum(cost)
                from fleet_daily where day>=%s and day<%s""",
                (start, end),
            ).fetchone()
            assert total == 1680 and active == len(trips)
            assert mpg == pytest.approx(
                sum(t["distance"] for t in trips) / sum(t["fuel_consumed"] for t in trips)
            )
            assert compliance == pytest.approx(
                sum(row["maintenance_status"] == "Completed" for row in due) / len(due)
            )
            assert hours == pytest.approx(sum(row["downtime_hours"] for row in maintenance) / total)
            assert float(cost) == pytest.approx(sum(row["maintenance_cost"] for row in maintenance))
            assert (
                db.execute(
                    "select count(distinct fleet_group) from fleet_daily where vehicle_id='V0000000' and day>=%s and day<%s",
                    (start, end),
                ).fetchone()[0]
                >= 2
            )
    finally:
        spark.stop()

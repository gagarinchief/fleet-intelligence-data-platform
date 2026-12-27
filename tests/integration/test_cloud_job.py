"""Exercise the actual EMR entry point with local Spark and temporary files."""

import json

import pytest

from cloud.job import transform
from src.lake import session


def test_trip_day_validation_and_utc(tmp_path):
    spark = session("cloud-contract")
    try:
        path = tmp_path / "trips.json"
        output = tmp_path / "daily"
        trip = {
            "trip_id": "1",
            "start_timestamp": "2026-01-02T00:15:00+02:00",
            "distance": 12.34,
            "idle_duration": 1,
        }
        for records in (
            [trip, trip],
            [{**trip, "distance": -1}],
            [{**trip, "idle_duration": None}],
        ):
            path.write_text("\n".join(map(json.dumps, records)))
            with pytest.raises(ValueError, match="Invalid or duplicate"):
                transform(spark, str(path), str(output))
            assert not output.exists()
        path.write_text(json.dumps(trip))
        transform(spark, str(path), str(output))
        daily = spark.read.parquet(str(output))
        assert daily.dtypes == [
            ("trip_day", "date"),
            ("trips", "bigint"),
            ("distance_hundredths", "bigint"),
            ("idle_minutes", "bigint"),
        ]
        row = daily.first()
        assert str(row.trip_day) == "2026-01-01"
        assert row[1:] == (1, 1234, 1)
    finally:
        spark.stop()

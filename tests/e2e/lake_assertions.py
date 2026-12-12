from src.lake import read, session
from src.warehouse.db import connect


def test_persisted_events():
    spark = session("verify-sinks")
    try:
        raw = read(spark, "bronze/events")
        events = read(spark, "silver/events")
        assert raw.where("payload not like '%}'").count() > 0
        assert events.where("age_seconds>600").count() > 0
        assert events.count() == events.select("dataset", "event_id").distinct().count()
        with connect() as db:
            total = db.execute("select sum(events) from event_window").fetchone()[0]
            assert 0 < total <= events.where("age_seconds<=600").count()
        assert (
            read(spark, "gold/fleet_group").where("utilization between 0 and 1 and mpg>0").count()
            > 0
        )
    finally:
        spark.stop()

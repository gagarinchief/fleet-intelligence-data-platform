from src.observability.exporter import FleetCollector
from src.warehouse.db import connect


def test_exporter_reads_database():
    class Offsets:
        @staticmethod
        def get_watermark_offsets(partition, timeout):
            return 0, 1000

    with connect() as db:
        unresolved = db.execute(
            "select count(*) from quarantine where resolved_at is null"
        ).fetchone()[0]
    metrics = {f.name: f.samples for f in FleetCollector(Offsets()).collect()}
    assert metrics["fleet_quarantine_open"][0].value == unresolved
    assert "fleet_kafka_lag" in metrics

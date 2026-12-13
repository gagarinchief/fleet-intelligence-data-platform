"""Journal standard OpenLineage events locally, without an external endpoint."""

from datetime import UTC, datetime
from uuid import UUID

from openlineage.client.event_v2 import InputDataset, Job, OutputDataset, Run, RunEvent, RunState
from openlineage.client.serde import Serde

LAKE = "s3://fleet"
SQL = "postgresql://postgres:5432"
KAFKA = "kafka://kafka:9092"
SOURCE = "https://github.com/gagarinchief/fleet-intelligence-data-platform"


def event(run_id, pipeline, phase, replay=False, with_events=False):
    if pipeline == "batch":
        inputs = [(LAKE, "bronze/batch" if replay else "landing")]
        outputs = [
            (LAKE, x)
            for x in ["silver/batch", "gold/vehicle_day", "gold/fleet_group", "gold/quality"]
        ]
        outputs.extend(
            (SQL, "fleet.public." + t)
            for t in ("fact_trip", "fact_vehicle_day", "fact_maintenance", "dim_vehicle")
        )
        if with_events:
            inputs.append((LAKE, "silver/events"))
            outputs.extend(
                [
                    (LAKE, "gold/telemetry"),
                    (LAKE, "gold/diagnostics"),
                    (SQL, "fleet.public.fact_diagnostic_event"),
                    (SQL, "fleet.public.fact_vehicle_telemetry_daily"),
                ]
            )
    elif pipeline == "stream":
        inputs = [(KAFKA, "telemetry"), (KAFKA, "diagnostics")]
        outputs = [(LAKE, "bronze/events"), (LAKE, "silver/events")]
    else:
        raise ValueError(pipeline)
    result = RunEvent(
        eventTime=datetime.now(UTC).isoformat(),
        producer=SOURCE,
        eventType=RunState[phase],
        job=Job(namespace="fleet.local", name=pipeline),
        run=Run(runId=str(UUID(run_id))),
        inputs=[InputDataset(namespace=ns, name=n) for ns, n in inputs],
        outputs=[OutputDataset(namespace=ns, name=n) for ns, n in outputs]
        if phase == "COMPLETE"
        else [],
    )
    return Serde.to_json(result)


def record(db, run, pipeline, phase, replay=False, with_events=False):
    db.execute(
        "insert into lineage_event(run_id,event_type,body) values(%s,%s,%s::jsonb) on conflict do nothing",
        (run, phase, event(run, pipeline, phase, replay, with_events)),
    )


if __name__ == "__main__":
    from src.warehouse.db import connect

    with connect() as db:
        for row in db.execute("select body::text from lineage_event order by recorded_at"):
            print(row[0])

from src.data_quality.policy import Result
from src.data_quality.validate import audit, valid
from src.lake import merge, read
from src.observability.metrics import execution, persist
from src.streaming.source import NAMES, bronze
from src.warehouse.db import connect


def process(frame, epoch):
    if frame.isEmpty():
        return
    with execution("stream", str(epoch)) as state:
        frame.persist()
        try:
            typed = bronze(frame, epoch)
            checked, _ = audit(typed, NAMES, state)
            try:
                accepted = valid(checked)
                merge(accepted, "silver/events", ["dataset", "event_id"])
                stored = read(frame.sparkSession, "silver/events").select("origin")
                n = accepted.select("origin").join(stored, "origin", "left_semi").count()
                state["written"] = n
                result = Result(
                    "events", "reconciliation", state["processed"], state["processed"] - n
                )
                persist(state["run"], [result])
                if result.failed:
                    raise ValueError("Missing Silver events")
                fixes = accepted.filter("event_id like 'repair-%'").select("event_id").collect()
                if fixes:
                    with connect() as db, db.cursor() as cur:
                        cur.executemany(
                            "update quarantine set resolved_at=now() where resolution_id=%s",
                            [tuple(r) for r in fixes],
                        )
            finally:
                checked.unpersist()
        finally:
            frame.unpersist()


def write_windows(frame, epoch):
    # Fully consume each stateful micro-batch, including an empty one.
    rows = frame.collect()
    if rows:
        with connect() as db, db.cursor() as cur:
            cur.executemany(
                """insert into event_window values(%s,%s,%s,%s)
                on conflict(starts,dataset) do update set events=excluded.events,mean_speed=excluded.mean_speed""",
                [tuple(r) for r in rows],
            )

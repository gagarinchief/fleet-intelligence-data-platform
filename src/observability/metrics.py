import json
from contextlib import contextmanager
from uuid import uuid4

from src.observability.lineage import record
from src.warehouse.db import connect


@contextmanager
def execution(pipeline: str, window: str, replay=False):
    run = uuid4().hex
    with connect() as db:
        db.execute(
            "insert into pipeline_run(run_id,pipeline,window_id) values(%s,%s,%s)",
            (run, pipeline, window),
        )
        record(db, run, pipeline, "START", replay)
    state = {"run": run, "pipeline": pipeline, "window": window}
    print(json.dumps(state))
    try:
        yield state
    except BaseException as e:
        state.update(status="FAILED", error=f"{type(e).__name__}: {str(e)[:350]}")
        raise
    else:
        state.update(status="SUCCESS")
    finally:
        with connect() as db:
            record(
                db,
                run,
                pipeline,
                "COMPLETE" if state["status"] == "SUCCESS" else "FAIL",
                replay,
                state.get("with_events", False),
            )
            row = db.execute(
                """update pipeline_run set ended=clock_timestamp(),status=%s,received=%s,
            processed=%s,rejected=%s,written=%s,duplicates=%s,late=%s,freshness_seconds=%s,quality_seconds=%s,error=%s
            where run_id=%s returning extract(epoch from ended-started)::float""",
                tuple(
                    state.get(k)
                    for k in (
                        "status",
                        "received",
                        "processed",
                        "rejected",
                        "written",
                        "duplicates",
                        "late",
                        "freshness_seconds",
                        "quality_seconds",
                        "error",
                        "run",
                    )
                ),
            ).fetchone()
            state["duration_seconds"] = row[0]
        print(json.dumps(state))


def persist(run, results, observations=()):
    with connect() as db, db.cursor() as cur:
        cur.executemany(
            """insert into fact_data_quality
            (run_id,dataset,rule_name,evaluated,failed,severity,threshold_pct,status)
            values(%s,%s,%s,%s,%s,%s,%s,%s)""",
            [result.record(run) for result in results],
        )
        if observations:
            cur.executemany(
                """insert into dataset_observation(run_id,dataset,newest_source,mean_publish_to_check_s)
            values(%s,%s,%s,extract(epoch from statement_timestamp())::double precision-%s::double precision)""",
                [(run, *row) for row in observations],
            )


@contextmanager
def owner(pipeline):
    """Fence concurrent local writers, including manually launched jobs."""
    with connect() as db:
        db.autocommit = True
        key = {"batch": 87201, "stream": 87202}[pipeline]
        if not db.execute("select pg_try_advisory_lock(%s)", (key,)).fetchone()[0]:
            raise RuntimeError(f"Another {pipeline} driver is active")
        interrupted = db.execute(
            """update pipeline_run set status='FAILED',error='Driver exited without final status'
            where pipeline=%s and status='RUNNING' returning run_id""",
            (pipeline,),
        )
        for (old_run,) in interrupted.fetchall():
            record(db, old_run, pipeline, "FAIL")
        yield

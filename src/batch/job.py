import argparse
from datetime import date

from src.batch.marts import materialize
from src.batch.source import NAMES, ingest
from src.data_quality.policy import Result
from src.data_quality.validate import audit, valid
from src.generators.landing import days
from src.lake import merge, session
from src.observability.metrics import execution, owner, persist


def run(start, end, replay=False, inject=False):
    with owner("batch"), execution("batch", f"{start}/{end}", replay) as state:
        spark = session("fleet-batch")
        try:
            raw = ingest(spark, start, end, replay)
            checked, results = audit(raw, NAMES, state, list(days(start, end)))
            try:
                published = materialize(valid(checked), start, end, inject)
                state["with_events"] = "fact_diagnostic_event" in published
                n = sum(published[k] for k in ("fact_trip", "fact_maintenance", "vehicle_snapshot"))
                group_count = state["reference_rows"]
                expected = state["processed"] - group_count
                reconciliation = Result("batch", "reconciliation", expected, abs(expected - n))
                persist(state["run"], [reconciliation])
                if reconciliation.failed:
                    raise ValueError("Source and warehouse counts differ")
                state["written"] = n
                summary = spark.createDataFrame(
                    [r.record(state["run"]) for r in [*results, reconciliation]],
                    "run_id string,dataset string,rule string,evaluated long,failed long,severity string,threshold int,status string",
                )
                merge(summary, "gold/quality", ["run_id", "dataset", "rule"])
            finally:
                checked.unpersist()
        finally:
            spark.stop()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("start", type=date.fromisoformat)
    p.add_argument("end", type=date.fromisoformat)
    p.add_argument("--replay", action="store_true")
    p.add_argument("--inject", action="store_true")
    run(**vars(p.parse_args()))

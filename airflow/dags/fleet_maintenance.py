"""Independent operator-initiated replay and scheduled warehouse audit."""

from datetime import UTC, datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

DEFAULTS = {
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "execution_timeout": timedelta(minutes=45),
}
EPOCH = datetime(2026, 1, 1, tzinfo=UTC)

with DAG(
    "fleet_backfill",
    schedule=None,
    start_date=EPOCH,
    catchup=False,
    max_active_runs=1,
    params={
        "start": Param("2026-01-05", type="string", format="date"),
        "end": Param("2026-01-19", type="string", format="date"),
    },
    tags=["fleet", "recovery"],
    default_args=DEFAULTS,
) as backfill:

    def bounded(name, module):
        return BashOperator(
            task_id=name,
            append_env=True,
            env={"FIRST": "{{ params.start }}", "LAST": "{{ params.end }}"},
            bash_command="cd /app && python -m " + module + ' "$FIRST" "$LAST"',
        )

    replay = BashOperator(
        task_id="replay_bronze",
        append_env=True,
        env={"FIRST": "{{ params.start }}", "LAST": "{{ params.end }}"},
        bash_command='cd /app && python -m src.batch.job "$FIRST" "$LAST" --replay',
    )
    (
        replay
        >> bounded("reconcile", "src.warehouse.verify")
        >> bounded("rebuild_marts", "scripts.dbt_fleet")
    )

with DAG(
    "fleet_quality_audit",
    schedule="15 */6 * * *",
    start_date=EPOCH,
    catchup=False,
    max_active_runs=1,
    tags=["fleet", "quality"],
    default_args=DEFAULTS,
) as audit:
    check = BashOperator(
        task_id="source_freshness",
        bash_command="cd /app && python -m scripts.dbt_fleet --action freshness",
    )
    verify = BashOperator(
        task_id="audit_published_data", bash_command="cd /app && python -m scripts.audit"
    )
    docs = BashOperator(
        task_id="publish_catalog",
        bash_command="cd /app && python -m scripts.dbt_fleet --action docs",
    )
    [check, verify] >> docs

"""Schedule only bounded work. Continuous streams own their own checkpoints."""

from datetime import UTC, datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

WINDOW = "{{ data_interval_start | ds }} {{ data_interval_end | ds }}"
with DAG(
    "fleet_daily",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
        "execution_timeout": timedelta(minutes=45),
    },
    tags=["fleet", "lakehouse"],
) as dag:
    land = BashOperator(
        task_id="land", bash_command="cd /app && python -m src.generators.landing " + WINDOW
    )
    publish = BashOperator(
        task_id="validate_and_publish", bash_command="cd /app && python -m src.batch.job " + WINDOW
    )
    verify = BashOperator(
        task_id="reconcile", bash_command="cd /app && python -m src.warehouse.verify " + WINDOW
    )
    manifest = BashOperator(
        task_id="validate_manifest",
        bash_command="cd /app && python -m scripts.landing_check " + WINDOW,
    )
    mart = BashOperator(
        task_id="dbt_build", bash_command="cd /app && python -m scripts.dbt_fleet " + WINDOW
    )
    snapshot = BashOperator(
        task_id="export_parquet", bash_command="cd /app && python -m src.cloud.export"
    )
    land >> manifest >> publish >> verify >> mart >> snapshot

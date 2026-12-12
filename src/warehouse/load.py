"""Use COPY into temporary relations, then publish the whole window atomically."""

from pathlib import Path

from src.warehouse.db import connect

TABLES = {
    "vehicle_snapshot": "day vehicle_id vehicle_type manufacturer model_year fuel_type fleet_group service_status",
    "fact_trip": "day trip_id vehicle_id start_timestamp end_timestamp distance fuel_consumed idle_duration operating_duration",
    "fact_maintenance": "day maintenance_id vehicle_id maintenance_type scheduled_date completion_date maintenance_status maintenance_cost downtime_hours odometer_at_service",
    "fact_vehicle_day": "day vehicle_id trips miles gallons minutes due on_time cost downtime",
    "fact_vehicle_telemetry_daily": "day vehicle_id samples mean_speed peak_temperature late",
    "fact_diagnostic_event": "day event_id vehicle_id diagnostic_code severity event_timestamp",
}


def publish(frames, groups, start, end, inject=False):
    results = {}
    with connect() as db, db.cursor() as cur:
        cur.execute("select pg_advisory_xact_lock(81022)")
        cur.execute(
            "insert into dim_date(day) select generate_series(%s::date,%s::date-1,'1 day')::date on conflict do nothing",
            (start, end),
        )
        cur.executemany(
            "insert into dim_fleet_group values(%s,%s) on conflict(fleet_group) do update set region=excluded.region",
            groups,
        )
        for table, frame in frames.items():
            cols = TABLES[table].split()
            columns = ",".join(cols)
            cur.execute(
                f"create temp table stg_{table} on commit drop as select {columns} from {table} with no data"
            )
            count = 0
            with cur.copy(f"copy stg_{table} ({columns}) from stdin") as cp:
                for row in frame.select(*cols).toLocalIterator():
                    cp.write_row(tuple(row))
                    count += 1
            cur.execute(f"delete from {table} where day>=%s and day<%s", (start, end))
            cur.execute(f"insert into {table}({columns}) select {columns} from stg_{table}")
            cur.execute(f"select count(*) from {table} where day>=%s and day<%s", (start, end))
            if cur.fetchone()[0] != count:
                raise ValueError(f"{table} count mismatch")
            results[table] = count
        cur.execute(Path("sql/scd.sql").read_text())
        for table in list(TABLES)[1:]:
            cur.execute(f"""update {table} f set vehicle_sk=v.vehicle_sk from dim_vehicle v
                where v.vehicle_id=f.vehicle_id and f.day>=v.valid_from and (v.valid_to is null or f.day<v.valid_to)
                and f.vehicle_sk is distinct from v.vehicle_sk""")
            cur.execute(f"""select count(*) from {table} f left join dim_vehicle v on f.vehicle_sk=v.vehicle_sk
                where v.vehicle_id is distinct from f.vehicle_id or f.day<v.valid_from or f.day>=v.valid_to""")
            if cur.fetchone()[0]:
                raise ValueError(f"Unmatched vehicle history in {table}")
        cur.execute(Path("sql/reconcile.sql").read_text(), (start, end))
        if cur.fetchone()[0]:
            raise ValueError("Trip totals do not reconcile")
        if inject:
            raise RuntimeError("Injected failure before commit")
    return results

"""Check published business and operational invariants without running Spark."""

from src.warehouse.db import connect


def audit():
    with connect() as db:
        for name, query in {
            "missing fleet days": "select not exists(select 1 from fleet_daily)",
            "invalid intervals": """select exists(select 1 from dim_vehicle a join dim_vehicle b on a.vehicle_id=b.vehicle_id
            and a.valid_from<b.valid_from and (a.valid_to is null or a.valid_to>b.valid_from))""",
            "source dispositions": """select exists(select 1 from operations where status='SUCCESS'
                and received<>processed+duplicates+rejected)""",
            "failed gate published": """select exists(select 1 from pipeline_run p join fact_data_quality q using(run_id)
                where p.status='SUCCESS' and q.status='FAIL')""",
            "incorrect group totals": """select exists(select 1 from
                (select day,sum(trips) n from analytics.fleet_group_day group by day) a full join
                (select day,sum(trips) n from fact_vehicle_day group by day) b using(day)
                where a.n is distinct from b.n)""",
        }.items():
            if db.execute(query).fetchone()[0]:
                raise ValueError(name)
            print("Passed", name)


if __name__ == "__main__":
    audit()

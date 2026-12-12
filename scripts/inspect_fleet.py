"""Read-only evidence for a screen-shared demonstration."""

import json
from collections import Counter

from src.initialize import storage
from src.warehouse.db import connect


def main():
    print("Kafka -> Spark -> MinIO Delta -> PostgreSQL -> Streamlit")
    print("Airflow -> daily files -> validation -> daily marts")
    objects = Counter()
    for item in storage().list_objects("fleet", recursive=True):
        if item.object_name.endswith(".parquet"):
            objects["/".join(item.object_name.split("/")[:2])] += 1
    print("Physical Parquet objects including prior versions")
    print(json.dumps(objects, indent=2, sort_keys=True))
    with connect() as db:
        for query in [
            "select pipeline,window_id,status,received,rejected,duplicates,late,written,round(seconds::numeric,2) seconds from operations order by started desc limit 6",
            "select dataset,reason,count(*) quarantined from quarantine group by 1,2 order by 3 desc limit 5",
            "select day,count(*) vehicles,round(100*avg((trips>0)::int),1) utilization,sum(trips) trips from fleet_daily group by 1 order by 1 desc limit 4",
            "select starts,dataset,events from event_window order by starts desc limit 4",
        ]:
            rows = db.execute(query)
            print("  ".join(c.name for c in rows.description))
            for row in rows:
                print("  ".join(map(str, row)))


if __name__ == "__main__":
    main()

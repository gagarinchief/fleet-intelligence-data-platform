"""Run in the job image after the stream and batch have stopped."""

import json

from src.initialize import storage
from src.warehouse.db import connect

with connect() as db:
    runs = db.execute("""select pipeline,min(started) started,sum(seconds) seconds,sum(received)::bigint received,sum(processed)::bigint processed,
        sum(written)::bigint written,sum(rejected)::bigint rejected,sum(duplicates)::bigint duplicates,
        sum(received)/sum(seconds) rows_per_second,sum(quality_seconds) quality_seconds from operations where status='SUCCESS' group by pipeline order by pipeline""")
    records = [
        dict(zip([c.name for c in runs.description], row, strict=True)) for row in runs.fetchall()
    ]
print(
    json.dumps(
        dict(
            metrics=records,
            bucket_bytes=sum(obj.size for obj in storage().list_objects("fleet", recursive=True)),
        ),
        default=str,
    )
)

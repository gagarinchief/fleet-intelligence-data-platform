"""Resubmit one corrected event under a stable audit identifier."""

import argparse
import json
from hashlib import sha256
from pathlib import Path

from confluent_kafka import Producer

from src.generators.fleet import encode
from src.warehouse.db import connect


def repair(origin, patch):
    with connect() as db:
        item = db.execute(
            "select dataset,payload,corrected_payload,resolved_at from quarantine where origin=%s for update",
            (origin,),
        ).fetchone()
        if not item or item[0] not in ("telemetry", "diagnostics") or item[3]:
            raise ValueError("Select an unresolved Kafka record")
        topic, raw, previous, _ = item
        try:
            row = json.loads(raw)
        except ValueError:
            row = {}
        row.update(patch)
        key = "repair-" + sha256(origin.encode()).hexdigest()[:24]
        row["event_id"] = key
        payload = encode(row)
        if previous and previous != payload:
            raise ValueError("A different payload is already pending for this origin")
        db.execute(
            "update quarantine set corrected_payload=%s,resolution_id=%s where origin=%s",
            (payload, key, origin),
        )
    producer = Producer({"bootstrap.servers": "kafka:9092", "enable.idempotence": True})
    errors = []
    producer.produce(
        topic,
        key=row["vehicle_id"],
        value=payload,
        on_delivery=lambda e, _: errors.append(str(e)) if e else None,
    )
    if producer.flush(30) or errors:
        raise RuntimeError(f"Delivery failed. Retry the same correction. {errors}")
    print(key)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("origin")
    p.add_argument("patch", type=Path)
    args = p.parse_args()
    repair(args.origin, json.loads(args.patch.read_text()))

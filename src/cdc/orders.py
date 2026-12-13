"""Postgres WAL -> Kafka Connect JSON -> registered Avro -> idempotent SQL history."""

import argparse
import io
import json
import os
import signal
import struct
import time
from functools import lru_cache
from pathlib import Path
from urllib.request import Request, urlopen
from uuid import uuid4

import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from fastavro import schemaless_reader, schemaless_writer

from src.warehouse.db import connect

REGISTRY = "http://registry:8081"
CONNECT = "http://connect:8083/connectors/fleet-orders"
SOURCE = "ops.public.work_orders"
TARGET = "fleet.work-orders.avro"
SCHEMA = json.loads(Path("schemas/work_order.avsc").read_text())
BROKER = {"bootstrap.servers": "kafka:9092"}


def api(url, method="GET", payload=None):
    body = json.dumps(payload).encode() if payload is not None else None
    request = Request(url, method=method, data=body, headers={"Content-Type": "application/json"})
    with urlopen(request, timeout=30) as reply:
        return json.load(reply)


def configure():
    admin = AdminClient(BROKER)
    for result in admin.create_topics(
        [NewTopic(name, 1, 1) for name in (SOURCE, TARGET)], request_timeout=25
    ).values():
        try:
            result.result()
        except KafkaException as e:
            if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    api(REGISTRY + "/config/" + TARGET + "-value", "PUT", {"compatibility": "BACKWARD_TRANSITIVE"})
    schema_id = api(
        REGISTRY + "/subjects/" + TARGET + "-value/versions", "POST", {"schema": json.dumps(SCHEMA)}
    )["id"]
    api(
        CONNECT + "/config",
        "PUT",
        {
            "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
            "database.hostname": "orders",
            "database.dbname": "orders",
            "database.port": "5432",
            "database.user": "orders",
            "database.password": "${env:ORDERS_PASSWORD}",
            "plugin.name": "pgoutput",
            "slot.name": "fleet_orders",
            "publication.name": "fleet_orders",
            "publication.autocreate.mode": "disabled",
            "topic.prefix": "ops",
            "table.include.list": "public.work_orders",
            "snapshot.mode": "initial",
            "tombstones.on.delete": "false",
            "tasks.max": "1",
            "key.converter": "org.apache.kafka.connect.json.JsonConverter",
            "key.converter.schemas.enable": "false",
            "value.converter": "org.apache.kafka.connect.json.JsonConverter",
            "value.converter.schemas.enable": "false",
        },
    )
    for _ in range(60):
        status = api(CONNECT + "/status")
        if status["tasks"] and status["tasks"][0]["state"] == "RUNNING":
            print(json.dumps({"connector": "running", "schema_id": schema_id}))
            return schema_id
        if status["tasks"] and status["tasks"][0]["state"] == "FAILED":
            raise RuntimeError("Debezium task failed. Check connect logs.")
        time.sleep(1)
    raise TimeoutError("Debezium task did not start")


def change(message, partition, offset):
    op = message["op"]
    if op not in ("r", "c", "u", "d"):
        raise ValueError(f"Unexpected operation {op}")
    row = message["before" if op == "d" else "after"]
    return dict(
        order_id=row["id"],
        vehicle_id=row["vehicle_id"],
        status=row["status"],
        change_kind=op,
        lsn=message["source"]["lsn"],
        source_partition=partition,
        source_offset=offset,
    )


def encode(row, schema_id):
    buf = io.BytesIO()
    buf.write(struct.pack(">BI", 0, schema_id))
    schemaless_writer(buf, SCHEMA, row)
    return buf.getvalue()


@lru_cache(maxsize=32)
def writer_schema(schema_id):
    return json.loads(api(REGISTRY + f"/schemas/ids/{schema_id}")["schema"])


def decode(payload):
    if len(payload) < 5 or payload[0] != 0:
        raise ValueError("Invalid registry header")
    schema_id = struct.unpack(">I", payload[1:5])[0]
    return schema_id, schemaless_reader(io.BytesIO(payload[5:]), writer_schema(schema_id), SCHEMA)


def store(payload):
    schema_id, row = decode(payload)
    with connect() as db:
        db.execute(
            """insert into work_order_change
            (source_partition,source_offset,order_id,vehicle_id,status,change_kind,lsn,schema_id)
            values (%(source_partition)s,%(source_offset)s,%(order_id)s,%(vehicle_id)s,%(status)s,%(change_kind)s,%(lsn)s,%(schema_id)s)
            on conflict(source_partition,source_offset) do nothing""",
            {**row, "schema_id": schema_id},
        )


def follow():
    schema_id = configure()
    stop = False

    def shutdown(*_):
        nonlocal stop
        stop = True

    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, shutdown)
    producer = Producer({**BROKER, "enable.idempotence": True, "message.timeout.ms": 15000})
    consumer = Consumer(
        {
            **BROKER,
            "group.id": "fleet-orders-v1",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([SOURCE, TARGET])
    try:
        while not stop:
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())
            if msg.topic() == SOURCE:
                row = change(json.loads(msg.value()), msg.partition(), msg.offset())
                errors = []
                producer.produce(
                    TARGET,
                    key=row["order_id"],
                    value=encode(row, schema_id),
                    on_delivery=lambda err, _, errors=errors: errors.append(str(err))
                    if err
                    else None,
                )
                if producer.flush(20) or errors:
                    raise RuntimeError(f"Avro delivery failed {errors}")
            else:
                store(msg.value())
            consumer.commit(message=msg, asynchronous=False)
    finally:
        consumer.close()


def demo():
    identifier = uuid4().hex
    # Delete only the transient order inserted here. Keep a second order active.
    with psycopg.connect(
        host="orders",
        dbname="orders",
        user="orders",
        password=os.environ["CDC_PASSWORD"],
        autocommit=True,
    ) as db:
        for _ in range(90):
            if db.execute("select 1 from pg_stat_replication where state='streaming'").fetchone():
                break
            time.sleep(1)
        else:
            raise TimeoutError("Source WAL replication did not start")
        db.execute("insert into work_orders values(%s,'V0000000','OPEN')", (identifier,))
        db.execute("update work_orders set status='DONE' where id=%s", (identifier,))
        db.execute("delete from work_orders where id=%s", (identifier,))
        db.execute(
            "insert into work_orders values(%s,'V0000000','OPEN')", (identifier + "-active",)
        )
    for _ in range(90):
        with connect() as db:
            ops = db.execute(
                "select change_kind,status from work_order_change where order_id=%s order by source_offset",
                (identifier,),
            ).fetchall()
            active = db.execute(
                "select order_id from current_work_orders where order_id in (%s,%s)",
                (identifier, identifier + "-active"),
            ).fetchall()
        if ops == [("c", "OPEN"), ("u", "DONE"), ("d", "DONE")] and active == [
            (identifier + "-active",)
        ]:
            print(json.dumps({"order": identifier, "history": ops, "active": active}))
            return
        time.sleep(1)
    raise TimeoutError(f"Work order changes incomplete: {ops}")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("mode", choices=["follow", "demo", "configure"])
    {"follow": follow, "demo": demo, "configure": configure}[p.parse_args().mode]()

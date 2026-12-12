import os
from pathlib import Path

import psycopg
from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic
from minio import Minio


def storage():
    return Minio(
        "minio:9000",
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=False,
    )


def setup():
    client = storage()
    if not client.bucket_exists("fleet"):
        client.make_bucket("fleet")
    admin = AdminClient({"bootstrap.servers": "kafka:9092"})
    topics = [NewTopic(n, 3, 1) for n in ("telemetry", "diagnostics")]
    for future in admin.create_topics(topics, request_timeout=25).values():
        try:
            future.result()
        except KafkaException as e:
            if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    with psycopg.connect() as db:
        db.execute(
            "create table if not exists migrations(name text primary key, applied timestamptz default now())"
        )
        for file in sorted(Path("sql").glob("[0-9]*.sql")):
            if db.execute(
                "insert into migrations(name) values(%s) on conflict do nothing returning name",
                (file.name,),
            ).fetchone():
                db.execute(file.read_text())
    print("Topics, bucket and migrations ready")


if __name__ == "__main__":
    setup()

from datetime import UTC, datetime
from time import monotonic
from uuid import uuid4

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition

from src.generators.fleet import Settings, event
from src.initialize import storage
from src.observability.metrics import owner


def test_real_kafka_round_trip():
    run = uuid4().hex
    topic, key, payload = event(Settings(), 8, datetime.now(UTC), run, "")[0]
    producer = Producer({"bootstrap.servers": "kafka:9092"})
    delivered = []
    producer.produce(topic, key=key, value=payload, callback=lambda e, m: delivered.append((e, m)))
    assert producer.flush(20) == 0
    err, message = delivered[0]
    assert not err
    consumer = Consumer(
        {"bootstrap.servers": "kafka:9092", "group.id": run, "enable.auto.commit": False}
    )
    try:
        consumer.assign([TopicPartition(topic, message.partition(), message.offset())])
        deadline = monotonic() + 15
        while monotonic() < deadline:
            result = consumer.poll(1)
            if result is not None:
                assert not result.error()
                assert result.key().decode() == key
                assert result.value().decode() == payload
                break
        else:
            pytest.fail("No Kafka message")
    finally:
        consumer.close()


def test_landing_object():
    item = storage().stat_object("fleet", "landing/2026-01-05/vehicles.json.gz")
    assert item.size > 0


def test_writer_exclusion():
    with owner("batch"), pytest.raises(RuntimeError, match="active"), owner("batch"):
        pytest.fail("Unexpected second owner")

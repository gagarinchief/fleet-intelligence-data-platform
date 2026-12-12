import argparse
import json
import signal
import time
from datetime import UTC, datetime
from uuid import uuid4

from confluent_kafka import Producer

from src.generators.fleet import FAULTS, Settings, event


def publish(cfg: Settings, count: int = 0, run: str | None = None, scenario: bool = False):
    run = run or uuid4().hex[:12]
    errors = []
    stopped = False

    def stop(*_):
        nonlocal stopped
        stopped = True

    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, stop)

    def delivered(err, _):
        if err:
            errors.append(str(err))

    client = Producer(
        {
            "bootstrap.servers": "kafka:9092",
            "enable.idempotence": True,
            "message.timeout.ms": 30000,
            "linger.ms": 15,
        }
    )
    start = time.monotonic()
    sent = seq = 0
    if scenario:
        count = 18
    try:
        while not stopped and (not count or seq < count):
            now = datetime.now(UTC)
            fault = (FAULTS[seq] if seq < len(FAULTS) else "") if scenario else None
            for topic, key, payload in event(cfg, seq, now, run, fault):
                while True:
                    try:
                        client.produce(
                            topic,
                            value=payload,
                            key=key,
                            timestamp=int(now.timestamp() * 1000),
                            on_delivery=delivered,
                        )
                        break
                    except BufferError:
                        client.poll(0.2)
                sent += 1
                client.poll(0)
            if errors:
                raise RuntimeError(errors[0])
            seq += 1
            if seq % 100 == 0:
                print(json.dumps(dict(run=run, queued=sent, topic=topic, key=key)))
            while not stopped and (delay := start + seq / cfg.rate - time.monotonic()) > 0:
                time.sleep(min(0.2, delay))
    finally:
        remaining = client.flush(32)
        if remaining or errors:
            raise RuntimeError(f"Undelivered: {remaining}, errors: {errors[:1]}")
    print(json.dumps(dict(run=run, delivered=sent, elapsed=time.monotonic() - start)))
    return sent


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=0)
    parser.add_argument("--run")
    parser.add_argument("--scenario", action="store_true")
    args = parser.parse_args()
    publish(Settings.env(), args.count, args.run, args.scenario)

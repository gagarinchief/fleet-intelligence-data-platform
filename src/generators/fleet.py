"""Pure synthetic sources. All times are UTC, distances miles and fuel US gallons."""

import json
import os
import random
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta

GROUPS = ("Atlantic", "Central", "Mountain", "Pacific")
FAULTS = ("duplicate", "missing", "type", "range", "late", "reorder", "reference", "malformed")


@dataclass(frozen=True)
class Settings:
    size: int = 120
    seed: int = 41
    rate: float = 8
    corruption: float = 0.06

    def __post_init__(self):
        if self.size < 1 or not 0 <= self.corruption <= 1 or not 0 < self.rate <= 1000000:
            raise ValueError("Check fleet size, events per second and corruption probability")

    @classmethod
    def env(cls):
        return cls(
            int(os.getenv("FLEET_SIZE", "120")),
            int(os.getenv("SEED", "41")),
            float(os.getenv("EVENT_RATE", "8")),
            float(os.getenv("CORRUPTION_RATE", "0.06")),
        )


def encode(row: dict) -> str:
    return json.dumps(row, separators=(",", ":"), allow_nan=False)


def vid(i: int) -> str:
    return f"V{i:07d}"


def meter(i: int, t: datetime) -> float:
    return round(10000 + i % 8000 + (t.timestamp() / 86400 - 18262) * 145, 2)


def batch(day: date, cfg: Settings) -> Iterator[tuple[str, dict]]:
    for group, region in zip(GROUPS, ("East", "Midwest", "Rockies", "West"), strict=True):
        yield "groups", dict(fleet_group=group, region=region)
    rng = random.Random(f"{cfg.seed}/{day}")
    start = datetime.combine(day, time(6), UTC)
    for i in range(cfg.size):
        vehicle = vid(i)
        group = GROUPS[(i + (day.toordinal() // 7 if i % 7 == 0 else 0)) % 4]
        service = (day.toordinal() + i) % 11 == 0
        yield (
            "vehicles",
            dict(
                vehicle_id=vehicle,
                vehicle_type=("Van", "Truck", "Tractor")[i % 3],
                manufacturer=("Atlas", "Cedar", "Summit")[i % 3],
                model_year=2017 + i % 8,
                fuel_type="Gasoline" if i % 3 == 0 else "Diesel",
                fleet_group=group,
                service_status="Service" if service else "Available",
            ),
        )
        if service:
            done = rng.random() > 0.19
            yield (
                "maintenance",
                dict(
                    maintenance_id=f"M{day}-{vehicle}",
                    vehicle_id=vehicle,
                    maintenance_type="Preventive" if i % 5 else "Repair",
                    scheduled_date=str(day),
                    completion_date=str(day) if done else None,
                    maintenance_status="Completed" if done else "Open",
                    maintenance_cost=round(rng.uniform(80, 1400), 2) if done else 0.0,
                    downtime_hours=round(rng.uniform(1, 9), 2),
                    odometer_at_service=meter(i, start),
                ),
            )
        elif rng.random() < (0.61 if day.weekday() > 4 else 0.91):
            minutes = rng.randint(120, 520)
            idle = rng.randint(4, minutes // 5)
            t = start + timedelta(minutes=rng.randint(0, 210))
            distance = round((minutes - idle) / 60 * rng.uniform(23, 51), 2)
            yield (
                "trips",
                dict(
                    trip_id=f"T{day}-{vehicle}",
                    vehicle_id=vehicle,
                    start_timestamp=t.isoformat(),
                    end_timestamp=(t + timedelta(minutes=minutes)).isoformat(),
                    distance=distance,
                    fuel_consumed=round(
                        distance / (rng.uniform(14, 19) - i % 3 * 3) + idle / 100, 2
                    ),
                    idle_duration=idle,
                    operating_duration=minutes,
                ),
            )


def event(
    cfg: Settings, seq: int, now: datetime, run: str, fault: str | None = None
) -> list[tuple[str, str, str]]:
    rng = random.Random(f"{cfg.seed}:{run}:{seq}")
    if fault is None:
        fault = rng.choice(FAULTS) if rng.random() < cfg.corruption else ""
    if fault and fault not in FAULTS:
        raise ValueError(fault)
    i = rng.randrange(cfg.size)
    key = vid(i)
    t = now - timedelta(seconds={"late": 1800, "reorder": 90}.get(fault, 1))
    row = dict(event_id=f"{run}-{seq}", vehicle_id=key, event_timestamp=t.isoformat())
    if seq % 9 == 8:
        topic = "diagnostics"
        row.update(
            diagnostic_code=rng.choice(["P0117", "P0300", "P0420"]),
            severity=rng.choice(["Info", "Warning", "Critical"]),
        )
    else:
        topic = "telemetry"
        speed = rng.choice([0, rng.randint(8, 78)])
        row.update(
            ingestion_timestamp=now.isoformat(),
            latitude=round(39 + rng.uniform(-2, 2), 5),
            longitude=round(-98 + rng.uniform(-3, 3), 5),
            speed=float(speed),
            odometer=meter(i, t),
            fuel_level=round(rng.uniform(3, 100), 2),
            engine_temperature=round(rng.uniform(75, 111), 1),
            engine_hours=round(meter(i, t) / 35, 2),
            engine_status="Running" if speed else "Idle",
            fuel_consumed=round(speed / 12 / 60 + 0.01, 3),
        )
    if fault == "missing":
        del row["vehicle_id"]
    elif fault == "reference":
        row["vehicle_id"] = key = "UNKNOWN"
    elif fault == "type":
        row["event_timestamp"] = "yesterday"
    elif fault == "range":
        if topic == "diagnostics":
            row["severity"] = "Extreme"
        else:
            row["speed"] = 999.0
    payload = encode(row)
    return [(topic, key, payload[:-4] if fault == "malformed" else payload)] * (
        2 if fault == "duplicate" else 1
    )

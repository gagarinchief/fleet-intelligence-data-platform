import json
from datetime import UTC, date, datetime

import pytest

from src.generators.fleet import FAULTS, Settings, batch, event
from src.generators.landing import days, files


def test_repeatable_and_related():
    day = date(2026, 1, 1)
    cfg = Settings()
    assert dict(files(day, cfg)) == dict(files(day, cfg))
    rows = list(batch(day, cfg))
    ids = {r["vehicle_id"] for k, r in rows if k == "vehicles"}
    assert len(ids) == cfg.size
    for k, r in rows:
        if k in ("maintenance", "trips"):
            assert r["vehicle_id"] in ids
        if k == "trips":
            assert (
                r["start_timestamp"] < r["end_timestamp"]
                and r["idle_duration"] < r["operating_duration"]
            )


@pytest.mark.parametrize("fault", FAULTS)
def test_injection(fault):
    t = datetime(2026, 1, 2, tzinfo=UTC)
    events = event(Settings(), 1, t, "abc", fault)
    _, key, raw = events[0]
    if fault == "malformed":
        with pytest.raises(json.JSONDecodeError):
            json.loads(raw)
        return
    r = json.loads(raw)
    assert {
        "type": r["event_timestamp"] == "yesterday",
        "missing": "vehicle_id" not in r,
        "reference": key == "UNKNOWN",
        "duplicate": len(events) == 2 and len(set(events)) == 1,
        "range": r["speed"] > 150,
        "late": "23:30" in raw,
        "reorder": "23:58" in raw,
    }[fault]


def test_config(monkeypatch):
    monkeypatch.setenv("FLEET_SIZE", "-1")
    with pytest.raises(ValueError):
        Settings.env()
    with pytest.raises(ValueError):
        list(days(date.today(), date.today()))

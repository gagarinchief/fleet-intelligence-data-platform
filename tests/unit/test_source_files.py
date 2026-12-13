import gzip
import json
import sys
from datetime import UTC, datetime

import pytest

from src.generators.fleet import FAULTS, Settings, event
from src.generators.landing import main


def test_file_writer_and_expected_vehicles(tmp_path, monkeypatch):
    monkeypatch.setenv("FLEET_SIZE", "35")
    monkeypatch.setattr(
        sys, "argv", ["landing", "2026-01-05", "2026-01-07", "--out", str(tmp_path)]
    )
    main()
    assert len(list(tmp_path.rglob("*.gz"))) == 8
    for file in tmp_path.glob("*/vehicles.json.gz"):
        with gzip.open(file) as data:
            assert len({json.loads(line)["vehicle_id"] for line in data}) == 35


@pytest.mark.parametrize("fault", FAULTS)
def test_diagnostics_contract(fault):
    now = datetime(2026, 1, 5, 12, tzinfo=UTC)
    rows = event(Settings(), 8, now, "diag", fault)
    topic, key, value = rows[0]
    assert topic == "diagnostics"
    if fault == "malformed":
        with pytest.raises(ValueError):
            json.loads(value)
    else:
        row = json.loads(value)
        assert row["event_id"] == "diag-8"
        assert ("vehicle_id" in row) == (fault != "missing")
        assert (len(rows) == 2) == (fault == "duplicate")
        assert (row["severity"] == "Extreme") == (fault == "range")
        assert (key == "UNKNOWN") == (fault == "reference")
        if fault == "type":
            with pytest.raises(ValueError):
                datetime.fromisoformat(row["event_timestamp"])
        else:
            assert (now - datetime.fromisoformat(row["event_timestamp"])).total_seconds() == {
                "late": 1800,
                "reorder": 90,
            }.get(fault, 1)

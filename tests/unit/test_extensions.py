import json
from datetime import date
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest

from scripts.dbt_fleet import build
from scripts.landing_check import validate
from src.cdc import orders
from src.cloud.export import WAREHOUSE, athena
from src.observability.lineage import event


@pytest.mark.parametrize("op", ["c", "r", "u", "d"])
def test_avro_wire_format_and_delete_image(op, monkeypatch):
    item = {"id": "wo-01", "vehicle_id": "V0000001", "status": "DONE"}
    message = {
        "op": op,
        "source": {"lsn": 3547},
        "after": None if op == "d" else item,
        "before": item if op == "d" else None,
    }
    row = orders.change(message, 2, 779)
    data = orders.encode(row, 258)
    assert data[:5] == bytes([0, 0, 0, 1, 2])
    lookup = Mock(return_value=orders.SCHEMA)
    monkeypatch.setattr(orders, "writer_schema", lookup)
    schema_id, decoded = orders.decode(data)
    lookup.assert_called_once_with(258)
    assert schema_id == 258 and decoded == row
    assert row["source_offset"] == 779 and row["order_id"] == "wo-01"


def test_unsupported_cdc_and_wire_header():
    with pytest.raises(ValueError):
        orders.change({"op": "t"}, 0, 0)
    for payload in [b"", b"\x00", b"abcdefg"]:
        with pytest.raises(ValueError):
            orders.decode(payload)


def test_lineage_run_identity():
    run = uuid4()
    initial = json.loads(event(run.hex, "batch", "START", True))
    final = json.loads(event(run.hex, "batch", "COMPLETE", True, True))
    assert final["run"]["runId"] == initial["run"]["runId"] == str(run)
    assert {d["name"] for d in final["inputs"]} == {"bronze/batch", "silver/events"}
    assert "gold/vehicle_day" in {d["name"] for d in final["outputs"]}
    assert not initial["outputs"]
    assert not json.loads(event(run.hex, "stream", "FAIL"))["outputs"]
    with pytest.raises(ValueError):
        event(run.hex, "invalid", "COMPLETE")


def athena_client():
    client = Mock()
    client.get_work_group.return_value = {
        "WorkGroup": {
            "Configuration": {
                "EnforceWorkGroupConfiguration": True,
                "BytesScannedCutoffPerQuery": 104857600,
                "ResultConfiguration": {"OutputLocation": "s3://example/results/"},
            }
        }
    }
    client.start_query_execution.return_value = {"QueryExecutionId": "q123"}
    return client


@pytest.mark.parametrize("state", ["FAILED", "CANCELLED", "SUCCEEDED"])
def test_athena_query_states(state):
    client = athena_client()
    client.get_query_execution.return_value = {"QueryExecution": {"Status": {"State": state}}}
    if state == "SUCCEEDED":
        client.get_query_results.return_value = {
            "ResultSet": {"Rows": [{}, {"Data": [{"VarCharValue": "4"}, {"VarCharValue": "91"}]}]}
        }
        assert athena(client, "example") == (4, 91)
    else:
        with pytest.raises(RuntimeError, match=state):
            athena(client, "example")
    assert client.start_query_execution.call_args.kwargs["WorkGroup"] == WAREHOUSE


def test_athena_budget_and_timeout():
    client = athena_client()
    with pytest.raises(ValueError):
        athena(client, "other")
    client.start_query_execution.assert_not_called()
    with pytest.raises(TimeoutError):
        athena(client, "example", timeout=0)
    client.stop_query_execution.assert_called_once_with(QueryExecutionId="q123")


def test_manifest_and_bounded_dbt():
    client = Mock()
    start, end = date(2026, 1, 1), date(2026, 1, 3)
    client.stat_object.return_value = SimpleNamespace(size=21, etag="verified")
    validate(client, start, end)
    assert client.stat_object.call_count == 8
    client.stat_object.return_value = SimpleNamespace(size=0, etag="")
    with pytest.raises(ValueError, match="Truncated"):
        validate(client, start, end)
    for first, last in [(end, start), (end, end), (None, end), (start, None)]:
        with pytest.raises(ValueError):
            build(first, last)

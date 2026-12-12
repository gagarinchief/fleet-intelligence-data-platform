import psycopg
import pytest

from src.data_quality.policy import Result
from src.warehouse import db


@pytest.mark.parametrize(
    ("rule", "failed", "status"),
    [
        ("range", 0, "PASS"),
        ("range", 25, "WARN"),
        ("range", 26, "FAIL"),
        ("freshness", 90, "WARN"),
        ("reconciliation", 1, "FAIL"),
        ("volume", 1, "FAIL"),
        ("completeness", 2, "FAIL"),
    ],
)
def test_threshold(rule, failed, status):
    assert Result("vehicles", rule, 100, failed).status == status


def test_db_retry(monkeypatch):
    monkeypatch.setenv("DB_ATTEMPTS", "3")
    calls = []

    def unavailable(**kwargs):
        calls.append(kwargs)
        raise psycopg.OperationalError()

    monkeypatch.setattr(db.psycopg, "connect", unavailable)
    monkeypatch.setattr(db.time, "sleep", lambda _: None)
    with pytest.raises(psycopg.OperationalError):
        db.connect()
    assert len(calls) == 3

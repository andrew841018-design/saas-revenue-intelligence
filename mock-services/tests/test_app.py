"""Unit tests for the HTTP layer with the DB layer stubbed (no database)."""

import random
from datetime import UTC, datetime
from typing import Any

import pytest
from fastapi.testclient import TestClient

from mock_services import pagination
from mock_services.app import create_app
from mock_services.faults import FaultConfig
from mock_services.resources import RESOURCES, Resource

DEAD_DSN = "postgresql://nobody:x@127.0.0.1:1/none?connect_timeout=2"

ROW = {
    "user_id": "usr_0000001",
    "email": "user0000001@example.test",
    "updated_at": "2026-01-01T00:00:00.000000Z",
    "signup_date": "2026-01-01",
}


class FetchStub:
    def __init__(self, rows: list[dict[str, Any]] | None = None, next_cursor: str | None = None):
        self.calls: list[dict[str, Any]] = []
        self.rows = rows or []
        self.next_cursor = next_cursor

    def __call__(
        self,
        dsn: str,
        resource: Resource,
        since: datetime | None,
        until: datetime | None,
        after: tuple[datetime, str] | None,
        limit: int,
    ) -> tuple[list[dict[str, Any]], str | None]:
        self.calls.append(
            {"resource": resource, "since": since, "until": until, "after": after, "limit": limit}
        )
        return [dict(r) for r in self.rows], self.next_cursor


@pytest.fixture
def stub(monkeypatch: pytest.MonkeyPatch) -> FetchStub:
    s = FetchStub(rows=[ROW], next_cursor="abc")
    monkeypatch.setattr(pagination, "fetch_page", s)
    return s


def _client(service: str = "users", faults: FaultConfig | None = None, **kw: Any) -> TestClient:
    return TestClient(
        create_app(service, DEAD_DSN, faults or FaultConfig(), random.Random(0), **kw),
        raise_server_exceptions=False,
    )


def test_default_params_and_response_shape(stub: FetchStub) -> None:
    resp = _client().get("/users")
    assert resp.status_code == 200
    assert resp.json() == {"data": [ROW], "next_cursor": "abc"}
    assert stub.calls == [
        {"resource": RESOURCES[0], "since": None, "until": None, "after": None, "limit": 500}
    ]


def test_params_are_parsed_and_passed(stub: FetchStub) -> None:
    cursor = pagination.encode_cursor(datetime(2026, 1, 2, tzinfo=UTC), "usr_0000009")
    resp = _client().get(
        "/users",
        params={
            "since": "2026-01-01T00:00:00Z",
            "until": "2026-02-01T08:00:00+08:00",
            "cursor": cursor,
            "limit": "1000",
        },
    )
    assert resp.status_code == 200
    call = stub.calls[0]
    assert call["since"] == datetime(2026, 1, 1, tzinfo=UTC)
    assert call["until"] == datetime(2026, 2, 1, tzinfo=UTC)
    assert call["after"] == (datetime(2026, 1, 2, tzinfo=UTC), "usr_0000009")
    assert call["limit"] == 1000


@pytest.mark.parametrize(
    "params",
    [
        {"limit": "0"},
        {"limit": "1001"},
        {"limit": "-1"},
        {"limit": "abc"},
        {"limit": "1.5"},
        {"since": "not-a-date"},
        {"since": "2026"},
        {"since": "2026-01-01T00:00:00"},
        {"until": "2026-01-01"},
        {"since": "0001-01-01T00:00:00+08:00"},
        {"until": "9999-12-31T23:59:59-08:00"},
        {"until": "' OR 1=1 --"},
        {"since": "2026-01-01T00:00:00Z'; DROP TABLE user_service.users; --"},
        {"cursor": "' OR 1=1 --"},
        {"cursor": "!!!"},
        {"cursor": ""},
    ],
)
def test_invalid_params_are_422_and_never_reach_db(stub: FetchStub, params: dict[str, str]) -> None:
    resp = _client().get("/users", params=params)
    assert resp.status_code == 422, resp.text
    assert stub.calls == []


@pytest.mark.parametrize(
    ("service", "mounted"),
    [
        ("users", {"/users"}),
        ("subscriptions", {"/subscriptions", "/subscription-events"}),
        ("payments", {"/payments"}),
        ("product_events", {"/events"}),
    ],
)
def test_each_service_mounts_only_its_endpoints(
    stub: FetchStub, service: str, mounted: set[str]
) -> None:
    client = _client(service)
    for path in ("/users", "/subscriptions", "/subscription-events", "/payments", "/events"):
        expected = 200 if path in mounted else 404
        assert client.get(path).status_code == expected, (service, path)


def test_unknown_service_fails_at_startup() -> None:
    with pytest.raises(ValueError):
        create_app("billing", DEAD_DSN, FaultConfig(), random.Random(0))


def test_health_503_when_db_unreachable() -> None:
    resp = _client().get("/health")
    assert resp.status_code == 503
    assert resp.json() == {"status": "error"}


def test_429_fault_sets_retry_after(stub: FetchStub) -> None:
    resp = _client(faults=FaultConfig(rate_429=1.0)).get("/users")
    assert resp.status_code == 429
    assert resp.headers["Retry-After"] == "5"
    assert stub.calls == []


def test_500_fault(stub: FetchStub) -> None:
    assert _client(faults=FaultConfig(rate_500=1.0)).get("/users").status_code == 500


def test_timeout_fault_sleeps_then_answers(stub: FetchStub) -> None:
    slept: list[float] = []
    client = _client(faults=FaultConfig(timeout_rate=1.0), sleep=slept.append)
    resp = client.get("/users")
    assert slept == [35.0]
    assert resp.status_code == 200


def test_faults_do_not_apply_to_health(monkeypatch: pytest.MonkeyPatch) -> None:
    slept: list[float] = []
    cfg = FaultConfig(timeout_rate=1.0, rate_429=1.0, rate_500=1.0)
    resp = _client(faults=cfg, sleep=slept.append).get("/health")
    assert resp.status_code == 503  # DB is dead, but no 429/500 fault and no sleep
    assert slept == []


def test_item_faults_are_applied_to_response(stub: FetchStub) -> None:
    cfg = FaultConfig(duplicate_rate=1.0, rename_field=("email", "email_address"))
    resp = _client(faults=cfg).get("/users")
    data = resp.json()["data"]
    assert len(data) == 2
    assert all("email" not in r and "email_address" in r for r in data)
    assert resp.json()["next_cursor"] == "abc"

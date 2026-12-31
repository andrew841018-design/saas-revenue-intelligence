"""Integration tests against a real Postgres (TEST_ADMIN_DSN): keyset pagination and boundaries."""

import base64
import math
import random
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg import sql

from mock_services.app import create_app
from mock_services.faults import FaultConfig
from mock_services.pagination import connect
from mock_services.resources import RESOURCES

pytestmark = pytest.mark.integration

T0 = datetime(2026, 1, 1, tzinfo=UTC)
TABLES = sorted({(r.schema, r.table) for r in RESOURCES})


@pytest.fixture
def db(mocks_dsn: str) -> Iterator[psycopg.Connection[Any]]:
    """Autocommit connection to the test database, all mock tables emptied."""
    with psycopg.connect(mocks_dsn, autocommit=True) as conn:
        conn.execute(
            sql.SQL("TRUNCATE {} CASCADE").format(
                sql.SQL(", ").join(sql.Identifier(s, t) for s, t in TABLES)
            )
        )
        yield conn


def _client(dsn: str, service: str, faults: FaultConfig | None = None) -> TestClient:
    return TestClient(create_app(service, dsn, faults or FaultConfig(), random.Random(0)))


def _insert_users(conn: psycopg.Connection[Any], stamps: list[tuple[str, datetime]]) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO user_service.users (user_id, email, signup_date, country,"
            " acquisition_channel, account_status, created_at, updated_at)"
            " VALUES (%s, %s, '2026-01-01', 'TW', 'organic', 'active', %s, %s)",
            [(uid, f"{uid}@example.test", ts, ts) for uid, ts in stamps],
        )


def _tied_dataset(n: int) -> list[tuple[str, datetime]]:
    """n users; most share one timestamp; inserted out of id order."""
    stamps = []
    for i in range(n):
        if i % 5 == 0:
            ts = T0 - timedelta(seconds=1)
        elif i % 7 == 0:
            ts = T0 + timedelta(microseconds=1)
        else:
            ts = T0
        stamps.append((f"usr_{i:07d}", ts))
    random.Random(42).shuffle(stamps)
    return stamps


def _expected_order(stamps: list[tuple[str, datetime]]) -> list[str]:
    return [uid for uid, _ in sorted(stamps, key=lambda s: (s[1], s[0]))]


def _fetch_all(
    client: TestClient, path: str, limit: int, max_pages: int, **params: str
) -> list[list[dict[str, Any]]]:
    """Follow next_cursor to the end and return the pages; fail instead of looping forever."""
    pages: list[list[dict[str, Any]]] = []
    cursor = None
    while len(pages) < max_pages:
        query = {**params, "limit": str(limit)}
        if cursor is not None:
            query["cursor"] = cursor
        resp = client.get(path, params=query)
        assert resp.status_code == 200, resp.text
        body = resp.json()
        pages.append(body["data"])
        cursor = body["next_cursor"]
        if cursor is None:
            return pages
    pytest.fail(f"pagination did not finish within {max_pages} pages")


@pytest.mark.parametrize("limit", [1, 7, 143, 500, 1000])
def test_pages_return_every_row_once_with_tied_timestamps(
    db: psycopg.Connection[Any], mocks_dsn: str, limit: int
) -> None:
    stamps = _tied_dataset(1001)  # 1001 = 7 * 143: exact-divisor limits end on a full page
    _insert_users(db, stamps)
    pages = _fetch_all(_client(mocks_dsn, "users"), "/users", limit, max_pages=1100)
    ids = [r["user_id"] for page in pages for r in page]
    assert len(ids) == len(set(ids))
    assert ids == _expected_order(stamps)
    assert len(pages) == math.ceil(1001 / limit)
    assert all(len(page) == limit for page in pages[:-1])


def test_limit_1000_returns_full_page_then_rest(
    db: psycopg.Connection[Any], mocks_dsn: str
) -> None:
    _insert_users(db, _tied_dataset(1001))
    client = _client(mocks_dsn, "users")
    first = client.get("/users", params={"limit": "1000"}).json()
    assert len(first["data"]) == 1000
    assert first["next_cursor"] is not None
    second = client.get("/users", params={"limit": "1000", "cursor": first["next_cursor"]}).json()
    assert len(second["data"]) == 1
    assert second["next_cursor"] is None


def test_default_limit_is_500(db: psycopg.Connection[Any], mocks_dsn: str) -> None:
    _insert_users(db, _tied_dataset(501))
    body = _client(mocks_dsn, "users").get("/users").json()
    assert len(body["data"]) == 500
    assert body["next_cursor"] is not None


def test_since_inclusive_until_exclusive(db: psycopg.Connection[Any], mocks_dsn: str) -> None:
    t1, t2 = T0 + timedelta(hours=1), T0 + timedelta(hours=2)
    stamps = [
        ("usr_0000001", T0),
        ("usr_0000002", t1 - timedelta(microseconds=1)),
        ("usr_0000003", t1),
        ("usr_0000004", t1),
        ("usr_0000005", t2 - timedelta(microseconds=1)),
        ("usr_0000006", t2),
    ]
    _insert_users(db, stamps)
    client = _client(mocks_dsn, "users")

    def ids(**params: str) -> list[str]:
        resp = client.get("/users", params=params)
        assert resp.status_code == 200, resp.text
        return [r["user_id"] for r in resp.json()["data"]]

    since, until = "2026-01-01T01:00:00Z", "2026-01-01T02:00:00Z"
    assert ids(since=since) == ["usr_0000003", "usr_0000004", "usr_0000005", "usr_0000006"]
    assert ids(until=until) == [f"usr_000000{i}" for i in range(1, 6)]
    assert ids(since=since, until=until) == ["usr_0000003", "usr_0000004", "usr_0000005"]
    assert ids(since="2026-01-01T09:00:00+08:00", until=until) == [  # same instant as `since`
        "usr_0000003",
        "usr_0000004",
        "usr_0000005",
    ]
    assert ids(since=since, until=since) == []
    assert ids(since=until, until=since) == []
    # The window still applies on later pages.
    pages = _fetch_all(client, "/users", 1, max_pages=10, since=since, until=until)
    assert [[r["user_id"] for r in page] for page in pages] == [
        ["usr_0000003"],
        ["usr_0000004"],
        ["usr_0000005"],
    ]


@pytest.mark.parametrize("resource", RESOURCES, ids=lambda r: r.path)
def test_empty_table(db: psycopg.Connection[Any], mocks_dsn: str, resource: Any) -> None:
    resp = _client(mocks_dsn, resource.service).get(resource.path)
    assert resp.status_code == 200
    assert resp.json() == {"data": [], "next_cursor": None}


def _insert_one_of_each(conn: psycopg.Connection[Any]) -> None:
    _insert_users(conn, [("usr_0000001", T0)])
    conn.execute(
        "INSERT INTO subscription_service.subscriptions VALUES"
        " ('sub_0000001', 'usr_0000001', 'pro', 'monthly', 'active', '2026-01-01',"
        " %s, %s, false, NULL, %s)",
        (T0, T0 + timedelta(days=31), T0),
    )
    conn.execute(
        "INSERT INTO subscription_service.subscription_events VALUES"
        " ('sev_0000001', 'sub_0000001', 'usr_0000001', 'created', 'pro', 'monthly', 'active',"
        " %s, %s)",
        (T0, T0 + timedelta(days=2, microseconds=5)),
    )
    conn.execute(
        "INSERT INTO payment_service.payments VALUES"
        " ('pay_0000001', 'usr_0000001', 'sub_0000001', NULL, 'charge', 49.00, 'USD',"
        " 'succeeded', 'card', %s, %s, %s),"
        " ('pay_0000002', 'usr_0000001', 'sub_0000001', 'pay_0000001', 'refund', 24.50, 'USD',"
        " 'pending', 'card', %s, NULL, %s)",
        (T0, T0, T0, T0 + timedelta(days=1), T0 + timedelta(days=1)),
    )
    conn.execute(
        "INSERT INTO product_event_service.product_events VALUES"
        " ('evt_00000001', 'usr_0000001', 'feature_used', %s, 'ses_1',"
        ' \'{"feature": "dashboard"}\', %s)',
        (T0, T0 + timedelta(days=3)),
    )


@pytest.mark.parametrize("resource", RESOURCES, ids=lambda r: r.path)
def test_rows_have_spec_columns(db: psycopg.Connection[Any], mocks_dsn: str, resource: Any) -> None:
    db_columns = [
        row[0]
        for row in db.execute(
            "SELECT column_name FROM information_schema.columns"
            " WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
            (resource.schema, resource.table),
        )
    ]
    assert list(resource.columns) == db_columns
    _insert_one_of_each(db)
    rows = _client(mocks_dsn, resource.service).get(resource.path).json()["data"]
    assert rows
    for row in rows:
        assert list(row) == list(resource.columns)


def test_value_formats(db: psycopg.Connection[Any], mocks_dsn: str) -> None:
    _insert_one_of_each(db)
    users = _client(mocks_dsn, "users").get("/users").json()["data"]
    assert users[0]["signup_date"] == "2026-01-01"
    assert users[0]["updated_at"] == "2026-01-01T00:00:00.000000Z"
    subs = _client(mocks_dsn, "subscriptions")
    sub = subs.get("/subscriptions").json()["data"][0]
    assert sub["cancel_at_period_end"] is False
    assert sub["canceled_at"] is None
    assert sub["start_date"] == "2026-01-01"
    sev = subs.get("/subscription-events").json()["data"][0]
    assert sev["received_at"] == "2026-01-03T00:00:00.000005Z"
    payments = _client(mocks_dsn, "payments").get("/payments").json()["data"]
    assert [p["amount"] for p in payments] == [49.0, 24.5]
    assert all(isinstance(p["amount"], float) for p in payments)
    assert payments[1]["original_payment_id"] == "pay_0000001"
    assert payments[1]["processed_at"] is None
    event = _client(mocks_dsn, "product_events").get("/events").json()["data"][0]
    assert event["properties"] == {"feature": "dashboard"}
    assert event["event_timestamp"] == "2026-01-01T00:00:00.000000Z"


def _snapshot(conn: psycopg.Connection[Any]) -> dict[str, str | None]:
    out = {}
    for schema, table in TABLES:
        row = conn.execute(
            sql.SQL("SELECT md5(string_agg(t::text, ',' ORDER BY t::text)) FROM {} t").format(
                sql.Identifier(schema, table)
            )
        ).fetchone()
        assert row is not None
        out[f"{schema}.{table}"] = row[0]
    return out


def _b64(text: str) -> str:
    return base64.urlsafe_b64encode(text.encode()).decode()


INJECTIONS = [
    "'; DROP TABLE user_service.users; --",
    "2026-01-01T00:00:00Z'; DELETE FROM user_service.users; --",
    "' OR '1'='1",
    "2026-01-01T00:00:00Z) OR (1=1",
]


@pytest.mark.parametrize("param", ["since", "until", "cursor"])
@pytest.mark.parametrize("value", INJECTIONS)
def test_sql_injection_is_422_and_tables_unchanged(
    db: psycopg.Connection[Any], mocks_dsn: str, param: str, value: str
) -> None:
    _insert_one_of_each(db)
    before = _snapshot(db)
    client = _client(mocks_dsn, "users")
    assert client.get("/users", params={param: value}).status_code == 422
    if param == "cursor":
        wrapped = _b64(f"2026-01-01T00:00:00.000000Z|{value}")
        assert client.get("/users", params={"cursor": wrapped}).status_code == 422
    assert _snapshot(db) == before
    assert all(before.values())


def test_item_faults_do_not_break_paging(db: psycopg.Connection[Any], mocks_dsn: str) -> None:
    stamps = _tied_dataset(60)
    _insert_users(db, stamps)
    cfg = FaultConfig(
        duplicate_rate=1.0, missing_field_rate=1.0, rename_field=("email", "email_address")
    )
    pages = _fetch_all(_client(mocks_dsn, "users", cfg), "/users", 7, max_pages=20)
    assert [len(page) for page in pages] == [14] * 8 + [8]  # every item duplicated
    rows = [r for page in pages for r in page]
    assert all("email" not in r for r in rows)
    assert all(len(r) == len(RESOURCES[0].columns) - 1 for r in rows)
    # Each item lost one field only, so its id is recoverable from user_id or the email.
    seen = {r.get("user_id") or r["email_address"].split("@")[0] for r in rows}
    assert seen == {uid for uid, _ in stamps}


def test_health_ok_with_live_db(mocks_dsn: str) -> None:
    resp = _client(mocks_dsn, "users").get("/health")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}


def test_service_is_read_only(db: psycopg.Connection[Any], mocks_dsn: str) -> None:
    with connect(mocks_dsn) as conn, pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
        conn.execute("DELETE FROM user_service.users")

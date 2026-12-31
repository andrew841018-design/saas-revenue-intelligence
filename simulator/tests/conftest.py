"""Integration fixtures: temporary `t_<random>` databases on the TEST_ADMIN_DSN server."""

import os
import uuid
from collections.abc import Callable, Iterator

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo

TABLES = {
    "user_service.users": "user_id",
    "subscription_service.subscriptions": "subscription_id",
    "subscription_service.subscription_events": "event_id",
    "payment_service.payments": "payment_id",
    "product_event_service.product_events": "event_id",
}


@pytest.fixture(scope="session")
def new_db() -> Iterator[Callable[[], str]]:
    """Factory: each call creates an empty database and returns its DSN. All are dropped at the
    end of the session."""
    admin_dsn = os.environ.get("TEST_ADMIN_DSN")
    if not admin_dsn:
        pytest.skip("TEST_ADMIN_DSN not set")
    names: list[str] = []

    def create() -> str:
        name = f"t_{uuid.uuid4().hex[:12]}"
        with psycopg.connect(admin_dsn, autocommit=True) as admin:
            admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        names.append(name)
        return make_conninfo(admin_dsn, dbname=name)

    yield create
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        for name in names:
            admin.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
            )


def table_hash(dsn: str, table: str, where: str = "true", exclude: tuple[str, ...] = ()) -> str:
    """md5 over all rows (ordered by primary key, or by every column if `exclude` drops it)."""
    schema, name = table.split(".")
    with psycopg.connect(dsn) as conn:
        cols = [
            r[0]
            for r in conn.execute(
                "SELECT column_name FROM information_schema.columns"
                " WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
                (schema, name),
            )
            if r[0] not in exclude
        ]
        row = sql.SQL("ROW({})::text").format(sql.SQL(", ").join(map(sql.Identifier, cols)))
        query = sql.SQL(
            "SELECT count(*), md5(coalesce(string_agg(r, '|' ORDER BY r), ''))"
            " FROM (SELECT {} AS r FROM {} WHERE {}) t"
        ).format(row, sql.Identifier(schema, name), sql.SQL(where))
        result = conn.execute(query).fetchone()
    assert result is not None
    return f"{result[0]}:{result[1]}"

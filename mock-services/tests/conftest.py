"""Shared fixtures. Integration tests get a temporary database loaded with the simulator DDL."""

import os
import uuid
from collections.abc import Iterator
from pathlib import Path

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo

DDL_PATH = Path(__file__).resolve().parents[2] / "simulator" / "simulator" / "ddl.sql"


@pytest.fixture(scope="session")
def mocks_dsn() -> Iterator[str]:
    """DSN of a fresh `t_<random>` database with the mocks DDL; dropped afterwards."""
    admin_dsn = os.environ.get("TEST_ADMIN_DSN")
    if not admin_dsn:
        pytest.skip("TEST_ADMIN_DSN not set")
    if not DDL_PATH.exists():
        pytest.fail(f"missing {DDL_PATH}")
    name = f"t_{uuid.uuid4().hex[:12]}"
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    dsn = make_conninfo(admin_dsn, dbname=name)
    try:
        with psycopg.connect(dsn) as conn:
            conn.execute(DDL_PATH.read_bytes())  # no params: multiple statements allowed
        yield dsn
    finally:
        with psycopg.connect(admin_dsn, autocommit=True) as admin:
            admin.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
            )

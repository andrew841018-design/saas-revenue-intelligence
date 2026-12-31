"""Cursors, timestamp parsing, keyset-paginated reads and JSON conversion (SPEC §5.2–5.3)."""

import base64
import binascii
import re
from datetime import UTC, date, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from mock_services.resources import Resource

_ID_RE = re.compile(r"[a-z]+_[0-9]+")
_CENT = Decimal("0.01")


def parse_timestamp(value: str) -> datetime:
    """Strict ISO 8601 with an explicit offset; returns UTC. Raises ValueError."""
    try:
        ts = datetime.fromisoformat(value)
        if ts.tzinfo is None or ts.utcoffset() is None:
            raise ValueError("needs a UTC offset or Z")
        return ts.astimezone(UTC)  # OverflowError near year 1 / 9999
    except (ValueError, OverflowError) as exc:
        raise ValueError(f"not an ISO 8601 timestamp with offset: {value!r}") from exc


def _iso_z(ts: datetime) -> str:
    return ts.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def encode_cursor(ts: datetime, row_id: str) -> str:
    return base64.urlsafe_b64encode(f"{_iso_z(ts)}|{row_id}".encode()).decode("ascii")


def decode_cursor(cursor: str) -> tuple[datetime, str]:
    """Inverse of encode_cursor. Raises ValueError on anything it did not produce."""
    try:
        raw = base64.b64decode(cursor.encode("ascii"), altchars=b"-_", validate=True)
        text = raw.decode("utf-8")
    except (UnicodeError, binascii.Error) as exc:
        raise ValueError("invalid cursor") from exc
    parts = text.split("|")
    if len(parts) != 2 or not _ID_RE.fullmatch(parts[1]):
        raise ValueError("invalid cursor")
    return parse_timestamp(parts[0]), parts[1]


def _json_value(value: Any) -> Any:
    if isinstance(value, datetime):  # before date: datetime is a date subclass
        return _iso_z(value)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value.quantize(_CENT, rounding=ROUND_HALF_UP))
    return value


def to_json_row(row: dict[str, Any]) -> dict[str, Any]:
    return {key: _json_value(value) for key, value in row.items()}


def connect(dsn: str) -> psycopg.Connection[dict[str, Any]]:
    conn = psycopg.connect(dsn, connect_timeout=5, row_factory=dict_row)
    conn.read_only = True
    conn.execute("SET TIME ZONE 'UTC'")
    return conn


def fetch_page(
    dsn: str,
    resource: Resource,
    since: datetime | None,
    until: datetime | None,
    after: tuple[datetime, str] | None,
    limit: int,
) -> tuple[list[dict[str, Any]], str | None]:
    """One page ordered by (incremental column, id); returns JSON rows and next_cursor."""
    inc = sql.Identifier(resource.incremental_column)
    key = sql.Identifier(resource.id_column)
    conditions: list[sql.Composable] = []
    params: list[Any] = []
    if since is not None:
        conditions.append(sql.SQL("{} >= %s").format(inc))
        params.append(since)
    if until is not None:
        conditions.append(sql.SQL("{} < %s").format(inc))
        params.append(until)
    if after is not None:
        conditions.append(sql.SQL("({}, {}) > (%s, %s)").format(inc, key))
        params.extend(after)
    where = sql.SQL(" WHERE ") + sql.SQL(" AND ").join(conditions) if conditions else sql.SQL("")
    query = sql.SQL("SELECT {cols} FROM {table}{where} ORDER BY {inc}, {key} LIMIT %s").format(
        cols=sql.SQL(", ").join(sql.Identifier(c) for c in resource.columns),
        table=sql.Identifier(resource.schema, resource.table),
        where=where,
        inc=inc,
        key=key,
    )
    params.append(limit + 1)  # one extra row tells whether another page exists
    with connect(dsn) as conn:
        rows = conn.execute(query, params).fetchall()
    next_cursor = None
    if len(rows) > limit:
        rows = rows[:limit]
        last = rows[-1]
        next_cursor = encode_cursor(last[resource.incremental_column], last[resource.id_column])
    return [to_json_row(r) for r in rows], next_cursor

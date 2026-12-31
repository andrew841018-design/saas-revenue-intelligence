"""Unit tests: timestamp parsing, cursor encode/decode, row serialization (no DB)."""

import base64
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from mock_services.pagination import decode_cursor, encode_cursor, parse_timestamp, to_json_row


def _b64(text: str) -> str:
    return base64.urlsafe_b64encode(text.encode()).decode()


def test_cursor_round_trip_keeps_microseconds() -> None:
    ts = datetime(2026, 1, 31, 23, 59, 59, 123456, tzinfo=UTC)
    assert decode_cursor(encode_cursor(ts, "usr_0000042")) == (ts, "usr_0000042")


def test_cursor_round_trip_whole_second_and_non_utc_input() -> None:
    ts = datetime(2026, 1, 1, 8, 0, 0, tzinfo=timezone(timedelta(hours=8)))
    decoded_ts, decoded_id = decode_cursor(encode_cursor(ts, "evt_00000001"))
    assert decoded_ts == ts
    assert decoded_ts.utcoffset() == timedelta(0)
    assert decoded_id == "evt_00000001"


def test_cursor_payload_is_iso_microseconds_pipe_id() -> None:
    ts = datetime(2026, 1, 1, tzinfo=UTC)
    raw = base64.urlsafe_b64decode(encode_cursor(ts, "pay_0000001")).decode()
    assert raw == "2026-01-01T00:00:00.000000Z|pay_0000001"


@pytest.mark.parametrize(
    "cursor",
    [
        "",
        "not base64!!",
        "' OR 1=1 --",
        "'; DROP TABLE user_service.users; --",
        _b64("no-separator"),
        _b64("2026-01-01T00:00:00Z|"),
        _b64("|usr_0000001"),
        _b64("garbage|usr_0000001"),
        _b64("2026-01-01T00:00:00|usr_0000001"),  # naive timestamp
        _b64("2026-01-01T00:00:00Z|usr_0000001|extra"),
        _b64("2026-01-01T00:00:00Z|' OR 1=1 --"),
        _b64("2026-01-01T00:00:00Z|usr_0000001\x00"),
        _b64("9999-12-31T23:59:59+00:00 x|usr_1"),
        base64.urlsafe_b64encode(b"\xff\xfe|usr_1").decode(),
        _b64("9999-12-31T23:59:59-08:00|usr_0000001"),
    ],
)
def test_decode_cursor_rejects_garbage(cursor: str) -> None:
    with pytest.raises(ValueError):
        decode_cursor(cursor)


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("2026-01-01T00:00:00Z", datetime(2026, 1, 1, tzinfo=UTC)),
        ("2026-01-01T08:00:00+08:00", datetime(2026, 1, 1, tzinfo=UTC)),
        ("2026-01-01T00:00:00.000001Z", datetime(2026, 1, 1, 0, 0, 0, 1, tzinfo=UTC)),
    ],
)
def test_parse_timestamp_accepts_aware_iso(text: str, expected: datetime) -> None:
    assert parse_timestamp(text) == expected


@pytest.mark.parametrize(
    "text",
    [
        "",
        "2026",  # pydantic lax mode would read this as Unix time
        "1767225600",
        "2026-01-01",  # date only, naive
        "2026-01-01T00:00:00",  # naive
        "yesterday",
        "2026-13-01T00:00:00Z",
        "' OR 1=1 --",
        "2026-01-01T00:00:00Z'; DROP TABLE x; --",
        "0001-01-01T00:00:00+08:00",  # valid ISO, but out of range once converted to UTC
        "9999-12-31T23:59:59-08:00",
    ],
)
def test_parse_timestamp_rejects(text: str) -> None:
    with pytest.raises(ValueError):
        parse_timestamp(text)


def test_to_json_row_formats_types() -> None:
    row = {
        "payment_id": "pay_0000001",
        "amount": Decimal("49.00"),
        "created_at": datetime(2026, 1, 1, 8, 0, tzinfo=timezone(timedelta(hours=8))),
        "processed_at": None,
        "signup_date": date(2026, 2, 28),
        "cancel_at_period_end": False,
        "properties": {"feature": "dashboard"},
    }
    assert to_json_row(row) == {
        "payment_id": "pay_0000001",
        "amount": 49.0,
        "created_at": "2026-01-01T00:00:00.000000Z",
        "processed_at": None,
        "signup_date": "2026-02-28",
        "cancel_at_period_end": False,
        "properties": {"feature": "dashboard"},
    }
    assert isinstance(to_json_row(row)["amount"], float)

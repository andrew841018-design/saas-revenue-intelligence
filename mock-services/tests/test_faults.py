"""Unit tests for fault injection (SPEC §5.4) with a seeded RNG."""

import random
from typing import Any

import pytest

from mock_services.faults import FaultConfig, apply_item_faults, roll_request

REQUIRED = ("user_id", "email", "signup_date", "updated_at")


def _rows(n: int) -> list[dict[str, Any]]:
    return [
        {
            "user_id": f"usr_{i:07d}",
            "email": f"user{i:07d}@example.test",
            "signup_date": "2026-01-01",
            "country": "TW",
            "updated_at": "2026-01-01T00:00:00.000000Z",
        }
        for i in range(n)
    ]


class FixedRandom(random.Random):
    """random() returns the given values in order; choice() is the normal seeded one."""

    def __init__(self, values: list[float]) -> None:
        super().__init__(0)
        self._values = list(values)

    def random(self) -> float:
        return self._values.pop(0)


def test_all_faults_off_by_default() -> None:
    cfg = FaultConfig.from_env({})
    assert cfg == FaultConfig()
    assert cfg.timeout_seconds == 35.0
    rng = random.Random(1)
    for _ in range(1000):
        assert roll_request(cfg, rng) == (0.0, None)
    rows = _rows(200)
    assert apply_item_faults([dict(r) for r in rows], REQUIRED, cfg, rng) == rows


def test_from_env_reads_values_and_treats_empty_as_default() -> None:
    cfg = FaultConfig.from_env(
        {
            "FAULT_TIMEOUT_RATE": "0.1",
            "FAULT_TIMEOUT_SECONDS": "2",
            "FAULT_429_RATE": "0.2",
            "FAULT_500_RATE": "0.3",
            "FAULT_DUPLICATE_RATE": "0.4",
            "FAULT_MISSING_FIELD_RATE": "",
            "FAULT_RENAME_FIELD": "email:email_address",
        }
    )
    assert cfg == FaultConfig(
        timeout_rate=0.1,
        timeout_seconds=2.0,
        rate_429=0.2,
        rate_500=0.3,
        duplicate_rate=0.4,
        missing_field_rate=0.0,
        rename_field=("email", "email_address"),
    )


@pytest.mark.parametrize(
    "env",
    [
        {"FAULT_429_RATE": "1.5"},
        {"FAULT_500_RATE": "-0.1"},
        {"FAULT_DUPLICATE_RATE": "abc"},
        {"FAULT_TIMEOUT_RATE": "nan"},
        {"FAULT_TIMEOUT_SECONDS": "-1"},
        {"FAULT_RENAME_FIELD": "email"},
        {"FAULT_RENAME_FIELD": "email:"},
        {"FAULT_RENAME_FIELD": ":x"},
        {"FAULT_RENAME_FIELD": "a:b:c"},
    ],
)
def test_from_env_rejects_bad_values(env: dict[str, str]) -> None:
    with pytest.raises(ValueError):
        FaultConfig.from_env(env)


def test_timeout_fault_sleeps_configured_seconds() -> None:
    cfg = FaultConfig(timeout_rate=1.0, timeout_seconds=35.0)
    assert roll_request(cfg, random.Random(1)) == (35.0, None)


def test_429_fault() -> None:
    assert roll_request(FaultConfig(rate_429=1.0), random.Random(1)) == (0.0, 429)


def test_500_fault() -> None:
    assert roll_request(FaultConfig(rate_500=1.0), random.Random(1)) == (0.0, 500)


def test_request_fault_uses_rate_as_probability() -> None:
    # random() < rate triggers: 0.29 < 0.3 hits, 0.31 does not.
    cfg = FaultConfig(rate_500=0.3)
    assert roll_request(cfg, FixedRandom([0.0, 0.0, 0.29])) == (0.0, 500)
    assert roll_request(cfg, FixedRandom([0.0, 0.0, 0.31])) == (0.0, None)


def test_request_fault_rate_roughly_matches_seeded() -> None:
    cfg = FaultConfig(rate_429=0.25)
    rng = random.Random(7)
    hits = sum(roll_request(cfg, rng)[1] == 429 for _ in range(4000))
    assert 850 < hits < 1150


def test_duplicate_fault_repeats_item_right_after_itself() -> None:
    rows = _rows(3)
    out = apply_item_faults(
        [dict(r) for r in rows], REQUIRED, FaultConfig(duplicate_rate=1.0), random.Random(1)
    )
    assert out == [rows[0], rows[0], rows[1], rows[1], rows[2], rows[2]]


def test_duplicate_fault_partial_rate_keeps_order_and_all_items() -> None:
    rows = _rows(500)
    out = apply_item_faults(
        [dict(r) for r in rows], REQUIRED, FaultConfig(duplicate_rate=0.2), random.Random(3)
    )
    deduped = [r for i, r in enumerate(out) if i == 0 or r != out[i - 1]]
    assert deduped == rows
    assert 60 < len(out) - len(rows) < 140


def test_missing_field_fault_removes_exactly_one_required_field() -> None:
    rows = _rows(300)
    out = apply_item_faults(
        [dict(r) for r in rows], REQUIRED, FaultConfig(missing_field_rate=1.0), random.Random(5)
    )
    assert len(out) == len(rows)
    removed = set()
    for before, after in zip(rows, out, strict=True):
        missing = set(before) - set(after)
        assert len(missing) == 1
        assert missing <= set(REQUIRED)
        removed |= missing
        assert set(after) == set(before) - missing
    assert removed == set(REQUIRED)  # the choice is random, not always the same field


def test_rename_fault_renames_field_in_every_item() -> None:
    rows = _rows(3)
    out = apply_item_faults(
        [dict(r) for r in rows],
        REQUIRED,
        FaultConfig(rename_field=("email", "email_address")),
        random.Random(1),
    )
    for before, after in zip(rows, out, strict=True):
        assert "email" not in after
        assert after["email_address"] == before["email"]


def test_rename_fault_ignores_items_without_the_field() -> None:
    rows = _rows(2)
    out = apply_item_faults(
        [dict(r) for r in rows],
        REQUIRED,
        FaultConfig(rename_field=("no_such", "x")),
        random.Random(1),
    )
    assert out == rows


def test_combined_item_faults_duplicates_are_identical() -> None:
    cfg = FaultConfig(
        duplicate_rate=1.0, missing_field_rate=1.0, rename_field=("email", "email_address")
    )
    out = apply_item_faults([dict(r) for r in _rows(50)], REQUIRED, cfg, random.Random(9))
    assert len(out) == 100
    for i in range(0, 100, 2):
        assert out[i] == out[i + 1]
        assert out[i] is not out[i + 1]

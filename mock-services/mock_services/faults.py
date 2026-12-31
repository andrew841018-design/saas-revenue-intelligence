"""Fault injection (SPEC §5.4). All faults default to off; randomness comes from an injected RNG."""

import math
import random
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

RETRY_AFTER_SECONDS = "5"


@dataclass(frozen=True)
class FaultConfig:
    timeout_rate: float = 0.0
    timeout_seconds: float = 35.0
    rate_429: float = 0.0
    rate_500: float = 0.0
    duplicate_rate: float = 0.0
    missing_field_rate: float = 0.0
    rename_field: tuple[str, str] | None = None

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> "FaultConfig":
        """Read FAULT_* variables; empty or unset means the default. Raises ValueError."""

        def number(name: str, default: float, upper: float | None) -> float:
            raw = env.get(name, "").strip()
            if not raw:
                return default
            value = float(raw)
            if not math.isfinite(value) or value < 0 or (upper is not None and value > upper):
                raise ValueError(f"{name}={raw!r} out of range")
            return value

        rename = None
        raw_rename = env.get("FAULT_RENAME_FIELD", "").strip()
        if raw_rename:
            parts = raw_rename.split(":")
            if len(parts) != 2 or not all(parts):
                raise ValueError(f"FAULT_RENAME_FIELD={raw_rename!r} must be old:new")
            rename = (parts[0], parts[1])
        return cls(
            timeout_rate=number("FAULT_TIMEOUT_RATE", 0.0, 1.0),
            timeout_seconds=number("FAULT_TIMEOUT_SECONDS", 35.0, None),
            rate_429=number("FAULT_429_RATE", 0.0, 1.0),
            rate_500=number("FAULT_500_RATE", 0.0, 1.0),
            duplicate_rate=number("FAULT_DUPLICATE_RATE", 0.0, 1.0),
            missing_field_rate=number("FAULT_MISSING_FIELD_RATE", 0.0, 1.0),
            rename_field=rename,
        )


def roll_request(cfg: FaultConfig, rng: random.Random) -> tuple[float, int | None]:
    """Per-request faults: (seconds to sleep before answering, error status or None)."""
    sleep = cfg.timeout_seconds if rng.random() < cfg.timeout_rate else 0.0
    hit_429 = rng.random() < cfg.rate_429
    hit_500 = rng.random() < cfg.rate_500
    return sleep, 429 if hit_429 else 500 if hit_500 else None


def apply_item_faults(
    rows: list[dict[str, Any]],
    required: tuple[str, ...],
    cfg: FaultConfig,
    rng: random.Random,
) -> list[dict[str, Any]]:
    """Per-item faults, in order: drop one required field, duplicate, rename."""
    out: list[dict[str, Any]] = []
    for row in rows:
        if rng.random() < cfg.missing_field_rate:
            row.pop(rng.choice(required), None)
        out.append(row)
        if rng.random() < cfg.duplicate_rate:
            out.append(dict(row))
    if cfg.rename_field is not None:
        old, new = cfg.rename_field
        for row in out:
            if old in row:
                row[new] = row.pop(old)
    return out

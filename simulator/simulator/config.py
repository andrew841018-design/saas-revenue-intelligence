"""Settings from environment variables (SPEC §2, §6.3)."""

import csv
import os
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]

DEFAULTS = {
    "SIM_SEED": "42",
    "SIM_HISTORY_MONTHS": "24",
    # SPEC §6.3 says 300, which gives ~7,400 subscriptions (< 12,000 target); proposed 520.
    "SIM_SIGNUPS_FIRST_MONTH": "520",
    "SIM_SIGNUP_GROWTH": "0.03",
    "SIM_SUBSCRIBE_RATE": "0.70",
    "SIM_PLAN_MIX": "starter:0.45,pro:0.35,business:0.15,enterprise:0.05",
    "SIM_ANNUAL_SHARE": "0.25",
    "SIM_CANCEL_RATE": "0.03",
    "SIM_RESUBSCRIBE_RATE": "0.10",
    "SIM_PLAN_CHANGE_RATE": "0.02",
    "SIM_PAYMENT_SUCCESS_RATE": "0.92",
    "SIM_PAYMENT_DELAY_RATE": "0.05",
    "SIM_REFUND_RATE": "0.02",
    "SIM_PARTIAL_REFUND_SHARE": "0.30",
    "SIM_EVENT_DAYS": "90",
    "SIM_EVENT_DELAY_RATE": "0.02",
    "SIM_PLANS_CSV": str(REPO_ROOT / "dbt" / "seeds" / "plans.csv"),
}


@dataclass(frozen=True)
class Config:
    dsn: str
    seed: int
    history_months: int
    signups_first_month: float
    signup_growth: float
    subscribe_rate: float
    plan_mix: tuple[tuple[str, float], ...]
    annual_share: float
    cancel_rate: float
    resubscribe_rate: float
    plan_change_rate: float
    payment_success_rate: float
    payment_delay_rate: float
    refund_rate: float
    partial_refund_share: float
    event_days: int
    event_delay_rate: float
    prices: dict[str, tuple[Decimal, Decimal]]  # plan_id -> (monthly_price, annual_price)


def read_prices(path: Path) -> dict[str, tuple[Decimal, Decimal]]:
    with path.open(newline="") as f:
        return {
            r["plan_id"]: (Decimal(r["monthly_price"]), Decimal(r["annual_price"]))
            for r in csv.DictReader(f)
        }


def _plan_mix(text: str) -> tuple[tuple[str, float], ...]:
    pairs = tuple((k.strip(), float(v)) for k, v in (p.split(":") for p in text.split(",")))
    if abs(sum(w for _, w in pairs) - 1) > 1e-6:
        raise ValueError(f"SIM_PLAN_MIX weights must sum to 1: {text}")
    return pairs


def load_config(env: Mapping[str, str] = os.environ) -> Config:
    def get(name: str) -> str:
        return env.get(name) or DEFAULTS[name]

    prices = read_prices(Path(get("SIM_PLANS_CSV")))
    mix = _plan_mix(get("SIM_PLAN_MIX"))
    unknown = {p for p, _ in mix} - prices.keys()
    if unknown:
        raise ValueError(f"SIM_PLAN_MIX has plans missing from plans.csv: {sorted(unknown)}")
    return Config(
        dsn=env.get("MOCKS_DSN", ""),
        seed=int(get("SIM_SEED")),
        history_months=int(get("SIM_HISTORY_MONTHS")),
        signups_first_month=float(get("SIM_SIGNUPS_FIRST_MONTH")),
        signup_growth=float(get("SIM_SIGNUP_GROWTH")),
        subscribe_rate=float(get("SIM_SUBSCRIBE_RATE")),
        plan_mix=mix,
        annual_share=float(get("SIM_ANNUAL_SHARE")),
        cancel_rate=float(get("SIM_CANCEL_RATE")),
        resubscribe_rate=float(get("SIM_RESUBSCRIBE_RATE")),
        plan_change_rate=float(get("SIM_PLAN_CHANGE_RATE")),
        payment_success_rate=float(get("SIM_PAYMENT_SUCCESS_RATE")),
        payment_delay_rate=float(get("SIM_PAYMENT_DELAY_RATE")),
        refund_rate=float(get("SIM_REFUND_RATE")),
        partial_refund_share=float(get("SIM_PARTIAL_REFUND_SHARE")),
        event_days=int(get("SIM_EVENT_DAYS")),
        event_delay_rate=float(get("SIM_EVENT_DELAY_RATE")),
        prices=prices,
    )

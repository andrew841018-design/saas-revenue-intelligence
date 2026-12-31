"""Pure business rules (SPEC §6.3, §6.4). No I/O, no randomness: callers pass the draws in."""

import calendar
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal

RETRY_INTERVAL = timedelta(days=3)
MAX_RETRIES = 3  # after the failed renewal charge: up to 3 retries, then canceled
PLAN_ORDER = ("starter", "pro", "business", "enterprise")
CYCLE_MONTHS = {"monthly": 1, "annual": 12}
CENT = Decimal("0.01")


@dataclass(frozen=True)
class Sub:
    """Current state of one subscription (SPEC §4.2) plus the retry bookkeeping of a past_due
    spell, which is not stored: it is derived from failed charges when state is loaded."""

    subscription_id: str
    user_id: str
    plan_id: str
    billing_cycle: str
    subscription_status: str
    start_date: date
    current_period_start: datetime
    current_period_end: datetime
    cancel_at_period_end: bool
    canceled_at: datetime | None
    updated_at: datetime
    retries: int = 0
    next_retry_at: datetime | None = None


# --- dates -----------------------------------------------------------------------------------


def add_months(dt: datetime, months: int) -> datetime:
    """Same day and time `months` later; the day is clamped to the month's last day."""
    total = dt.year * 12 + dt.month - 1 + months
    year, month = divmod(total, 12)
    month += 1
    day = min(dt.day, calendar.monthrange(year, month)[1])
    return dt.replace(year=year, month=month, day=day)


def month_index(start: datetime, at: datetime) -> int:
    """Number of whole months between `start` and `at` (anchored on start's day and time)."""
    n = (at.year - start.year) * 12 + at.month - start.month
    if add_months(start, n) > at:
        n -= 1
    return n


def next_period_end(sub: Sub, cycle: str) -> datetime:
    """End of the period that starts at the current period end. Periods stay anchored on the
    start day, so Jan 31 -> Feb 28 -> Mar 31."""
    end = sub.current_period_end
    anchor = datetime.combine(sub.start_date, end.timetz())
    elapsed = (end.year - anchor.year) * 12 + end.month - anchor.month
    return add_months(anchor, elapsed + CYCLE_MONTHS[cycle])


# --- state machine ---------------------------------------------------------------------------


def new_subscription(
    subscription_id: str, user_id: str, plan_id: str, billing_cycle: str, at: datetime
) -> Sub:
    return Sub(
        subscription_id=subscription_id,
        user_id=user_id,
        plan_id=plan_id,
        billing_cycle=billing_cycle,
        subscription_status="active",
        start_date=at.date(),
        current_period_start=at,
        current_period_end=add_months(at, CYCLE_MONTHS[billing_cycle]),
        cancel_at_period_end=False,
        canceled_at=None,
        updated_at=at,
    )


def _require_renewal(sub: Sub, at: datetime) -> None:
    if sub.subscription_status != "active" or at != sub.current_period_end:
        raise ValueError(f"{sub.subscription_id}: not at renewal")


def charge_due(sub: Sub) -> bool:
    """Whether reaching the period end means charging (not canceling)."""
    return sub.subscription_status == "active" and not sub.cancel_at_period_end


def end_scheduled_cancel(sub: Sub, at: datetime) -> Sub:
    """Period end of a subscription with cancel_at_period_end: canceled, no charge."""
    _require_renewal(sub, at)
    if not sub.cancel_at_period_end:
        raise ValueError(f"{sub.subscription_id}: no cancel scheduled")
    return replace(sub, subscription_status="canceled", canceled_at=at, updated_at=at)


def change_plan(sub: Sub, plan_id: str, billing_cycle: str, at: datetime) -> Sub:
    """Plan or cycle change; only allowed at renewal, before the renewal charge."""
    _require_renewal(sub, at)
    if not charge_due(sub):
        raise ValueError(f"{sub.subscription_id}: cancel scheduled")
    return replace(sub, plan_id=plan_id, billing_cycle=billing_cycle, updated_at=at)


def _advance(sub: Sub, at: datetime) -> Sub:
    return replace(
        sub,
        subscription_status="active",
        current_period_start=sub.current_period_end,
        current_period_end=next_period_end(sub, sub.billing_cycle),
        retries=0,
        next_retry_at=None,
        updated_at=at,
    )


def renewal_charged(sub: Sub, at: datetime, ok: bool) -> tuple[Sub, str | None]:
    """Result of the renewal charge: advance the period, or go past_due and retry later."""
    if not charge_due(sub) or at < sub.current_period_end:
        raise ValueError(f"{sub.subscription_id}: no renewal charge due")
    if ok:
        return _advance(sub, at), None
    past_due = replace(
        sub,
        subscription_status="past_due",
        retries=0,
        next_retry_at=at + RETRY_INTERVAL,
        updated_at=at,
    )
    return past_due, "past_due"


def retry_charged(sub: Sub, at: datetime, ok: bool) -> tuple[Sub, str | None]:
    """Result of a retry: recovered (period advances from the old end), still past_due, or
    canceled after the last allowed retry."""
    if sub.subscription_status != "past_due":
        raise ValueError(f"{sub.subscription_id}: not past_due")
    if ok:
        return _advance(sub, at), "recovered"
    retries = sub.retries + 1
    if retries >= MAX_RETRIES:
        canceled = replace(
            sub,
            subscription_status="canceled",
            canceled_at=at,
            retries=retries,
            next_retry_at=None,
            updated_at=at,
        )
        return canceled, "canceled"
    return replace(sub, retries=retries, next_retry_at=at + RETRY_INTERVAL), None


def schedule_cancel(sub: Sub, at: datetime) -> Sub:
    """Cancel at period end; status stays active."""
    if not charge_due(sub):
        raise ValueError(f"{sub.subscription_id}: cannot schedule cancel")
    return replace(sub, cancel_at_period_end=True, updated_at=at)


def plan_step(plan_id: str, billing_cycle: str, upgrade: bool) -> tuple[str, str] | None:
    """One step up or down: next plan tier; at the top (bottom) tier switch to annual (monthly).
    None if there is nowhere to go."""
    i = PLAN_ORDER.index(plan_id)
    if upgrade:
        if i + 1 < len(PLAN_ORDER):
            return PLAN_ORDER[i + 1], billing_cycle
        return (plan_id, "annual") if billing_cycle == "monthly" else None
    if i > 0:
        return PLAN_ORDER[i - 1], billing_cycle
    return (plan_id, "monthly") if billing_cycle == "annual" else None


# --- money and rates -------------------------------------------------------------------------


def charge_amount(
    prices: dict[str, tuple[Decimal, Decimal]], plan_id: str, billing_cycle: str
) -> Decimal:
    """prices[plan] = (monthly_price, annual_price) from plans.csv."""
    monthly, annual = prices[plan_id]
    return monthly if billing_cycle == "monthly" else annual


def refund_amount(original: Decimal, already_refunded: Decimal, partial: bool) -> Decimal:
    """Full or 50% refund, never more than what is left to refund. 0 means no refund."""
    wanted = (original / 2).quantize(CENT, rounding=ROUND_HALF_UP) if partial else original
    remaining = original - already_refunded
    if remaining <= 0:
        return Decimal("0")
    return min(wanted, remaining)


def cancel_probability(monthly_rate: float, billing_cycle: str) -> float:
    """Chance that a cancel gets scheduled during one billing period."""
    return 1 - (1 - monthly_rate) ** CYCLE_MONTHS[billing_cycle]


def monthly_signups(first_month: float, growth: float, index: int) -> float:
    return first_month * (1 + growth) ** index

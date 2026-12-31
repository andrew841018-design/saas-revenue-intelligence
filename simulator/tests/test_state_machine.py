"""Pure business rules (SPEC §6.3, §6.4): state machine, retries, plan changes, money, dates."""

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest

from simulator import rules

T0 = datetime(2027, 1, 31, 10, 15, 30, tzinfo=UTC)
PRICES = {
    "starter": (Decimal("19.00"), Decimal("190.00")),
    "pro": (Decimal("49.00"), Decimal("490.00")),
    "business": (Decimal("99.00"), Decimal("990.00")),
    "enterprise": (Decimal("199.00"), Decimal("1990.00")),
}


def new_sub(cycle: str = "monthly", at: datetime = T0) -> rules.Sub:
    return rules.new_subscription("sub_0000001", "usr_0000001", "pro", cycle, at)


# --- dates -----------------------------------------------------------------------------------


def test_add_months_clamps_to_month_end() -> None:
    assert rules.add_months(T0, 1) == datetime(2027, 2, 28, 10, 15, 30, tzinfo=UTC)
    leap = datetime(2028, 1, 31, tzinfo=UTC)
    assert rules.add_months(leap, 1) == datetime(2028, 2, 29, tzinfo=UTC)
    assert rules.add_months(datetime(2028, 2, 29, tzinfo=UTC), 12) == datetime(
        2029, 2, 28, tzinfo=UTC
    )
    assert rules.add_months(datetime(2026, 12, 15, tzinfo=UTC), 1) == datetime(
        2027, 1, 15, tzinfo=UTC
    )


def test_new_subscription_first_period() -> None:
    sub = new_sub()
    assert sub.subscription_status == "active"
    assert sub.start_date == date(2027, 1, 31)
    assert sub.current_period_start == T0
    assert sub.current_period_end == datetime(2027, 2, 28, 10, 15, 30, tzinfo=UTC)
    annual = new_sub("annual")
    assert annual.current_period_end == datetime(2028, 1, 31, 10, 15, 30, tzinfo=UTC)


def test_renewals_return_to_anchor_day_after_short_month() -> None:
    sub = new_sub()
    ends = []
    for _ in range(3):
        sub, event = rules.renewal_charged(sub, sub.current_period_end, ok=True)
        assert event is None
        ends.append(sub.current_period_end.date())
    # Jan 31 -> Feb 28 -> Mar 31 -> Apr 30 -> May 31
    assert ends == [date(2027, 3, 31), date(2027, 4, 30), date(2027, 5, 31)]


def test_leap_year_renewal() -> None:
    sub = rules.new_subscription("s", "u", "pro", "monthly", datetime(2028, 1, 31, tzinfo=UTC))
    assert sub.current_period_end == datetime(2028, 2, 29, tzinfo=UTC)
    sub, _ = rules.renewal_charged(sub, sub.current_period_end, ok=True)
    assert sub.current_period_start == datetime(2028, 2, 29, tzinfo=UTC)
    assert sub.current_period_end == datetime(2028, 3, 31, tzinfo=UTC)


# --- state machine ---------------------------------------------------------------------------


def test_successful_renewal_advances_period() -> None:
    sub = new_sub()
    at = sub.current_period_end
    renewed, event = rules.renewal_charged(sub, at, ok=True)
    assert event is None
    assert renewed.subscription_status == "active"
    assert renewed.current_period_start == at
    assert renewed.updated_at == at


def test_cancel_at_period_end_cancels_without_charge() -> None:
    sub = rules.schedule_cancel(new_sub(), T0 + timedelta(days=3))
    assert sub.cancel_at_period_end is True
    assert sub.subscription_status == "active"
    assert rules.charge_due(sub) is False
    end = sub.current_period_end
    canceled = rules.end_scheduled_cancel(sub, end)
    assert canceled.subscription_status == "canceled"
    assert canceled.canceled_at == end
    with pytest.raises(ValueError):
        rules.renewal_charged(sub, end, ok=True)


def test_charge_due_only_for_active_unflagged() -> None:
    sub = new_sub()
    assert rules.charge_due(sub) is True
    past_due, _ = rules.renewal_charged(sub, sub.current_period_end, ok=False)
    assert rules.charge_due(past_due) is False


def test_schedule_cancel_rejects_non_active_or_already_flagged() -> None:
    sub = rules.schedule_cancel(new_sub(), T0 + timedelta(days=1))
    with pytest.raises(ValueError):
        rules.schedule_cancel(sub, T0 + timedelta(days=2))
    past_due, _ = rules.renewal_charged(new_sub(), new_sub().current_period_end, ok=False)
    with pytest.raises(ValueError):
        rules.schedule_cancel(past_due, past_due.current_period_end)


def test_failed_renewal_goes_past_due_and_retries_every_3_days() -> None:
    sub = new_sub()
    end = sub.current_period_end
    sub, event = rules.renewal_charged(sub, end, ok=False)
    assert event == "past_due"
    assert sub.subscription_status == "past_due"
    assert sub.current_period_end == end  # period not advanced
    assert sub.next_retry_at == end + timedelta(days=3)
    sub, event = rules.retry_charged(sub, sub.next_retry_at, ok=False)
    assert event is None
    assert sub.subscription_status == "past_due"
    assert sub.next_retry_at == end + timedelta(days=6)


def test_retry_success_recovers_and_advances_from_old_period_end() -> None:
    sub = new_sub()
    end = sub.current_period_end
    sub, _ = rules.renewal_charged(sub, end, ok=False)
    assert sub.next_retry_at is not None
    sub, _ = rules.retry_charged(sub, sub.next_retry_at, ok=False)
    retry_at = sub.next_retry_at
    assert retry_at is not None
    sub, event = rules.retry_charged(sub, retry_at, ok=True)
    assert event == "recovered"
    assert sub.subscription_status == "active"
    assert sub.current_period_start == end
    assert sub.current_period_end == rules.add_months(T0, 2)
    assert sub.next_retry_at is None
    assert sub.retries == 0
    assert sub.updated_at == retry_at


def test_three_failed_retries_cancel() -> None:
    sub = new_sub()
    sub, _ = rules.renewal_charged(sub, sub.current_period_end, ok=False)
    events = []
    for _ in range(3):
        assert sub.next_retry_at is not None
        sub, event = rules.retry_charged(sub, sub.next_retry_at, ok=False)
        events.append(event)
    assert events == [None, None, "canceled"]
    assert sub.subscription_status == "canceled"
    assert sub.canceled_at == sub.updated_at
    assert sub.next_retry_at is None
    with pytest.raises(ValueError):
        rules.retry_charged(sub, sub.updated_at + timedelta(days=3), ok=True)


def test_retry_rejects_active_subscription() -> None:
    with pytest.raises(ValueError):
        rules.retry_charged(new_sub(), T0, ok=True)


# --- plan changes ----------------------------------------------------------------------------


def test_plan_step_up_and_down() -> None:
    assert rules.plan_step("starter", "monthly", upgrade=True) == ("pro", "monthly")
    assert rules.plan_step("enterprise", "monthly", upgrade=True) == ("enterprise", "annual")
    assert rules.plan_step("enterprise", "annual", upgrade=True) is None
    assert rules.plan_step("pro", "annual", upgrade=False) == ("starter", "annual")
    assert rules.plan_step("starter", "annual", upgrade=False) == ("starter", "monthly")
    assert rules.plan_step("starter", "monthly", upgrade=False) is None


def test_plan_change_only_at_renewal() -> None:
    sub = new_sub()
    with pytest.raises(ValueError):
        rules.change_plan(sub, "business", "monthly", T0 + timedelta(days=5))
    end = sub.current_period_end
    changed = rules.change_plan(sub, "business", "annual", end)
    assert (changed.plan_id, changed.billing_cycle) == ("business", "annual")
    assert changed.current_period_end == end  # the following charge advances the period
    renewed, _ = rules.renewal_charged(changed, end, ok=True)
    assert renewed.current_period_end == rules.add_months(T0, 13)  # Feb 29 2028 (anchor day 31)


def test_plan_change_rejected_for_scheduled_cancel() -> None:
    sub = rules.schedule_cancel(new_sub(), T0 + timedelta(days=1))
    with pytest.raises(ValueError):
        rules.change_plan(sub, "business", "monthly", sub.current_period_end)


# --- money -----------------------------------------------------------------------------------


def test_charge_amount_monthly_and_annual() -> None:
    assert rules.charge_amount(PRICES, "pro", "monthly") == Decimal("49.00")
    assert rules.charge_amount(PRICES, "pro", "annual") == Decimal("490.00")
    for monthly, annual in PRICES.values():
        assert annual == monthly * 10


def test_refund_full_and_partial() -> None:
    assert rules.refund_amount(Decimal("49.00"), Decimal("0"), partial=False) == Decimal("49.00")
    assert rules.refund_amount(Decimal("49.00"), Decimal("0"), partial=True) == Decimal("24.50")
    assert rules.refund_amount(Decimal("19.99"), Decimal("0"), partial=True) == Decimal("10.00")


def test_refund_capped_by_remaining_amount() -> None:
    # A prior partial refund leaves 24.50; a full refund may only take the remainder.
    assert rules.refund_amount(Decimal("49.00"), Decimal("24.50"), partial=False) == Decimal(
        "24.50"
    )
    assert rules.refund_amount(Decimal("49.00"), Decimal("40.00"), partial=True) == Decimal("9.00")
    assert rules.refund_amount(Decimal("49.00"), Decimal("49.00"), partial=True) == Decimal("0")
    # Corrected (lowered) original below what was already refunded: nothing left.
    assert rules.refund_amount(Decimal("10.00"), Decimal("24.50"), partial=False) == Decimal("0")


# --- rates -----------------------------------------------------------------------------------


def test_cancel_probability_per_period() -> None:
    assert rules.cancel_probability(0.03, "monthly") == pytest.approx(0.03)
    assert rules.cancel_probability(0.03, "annual") == pytest.approx(1 - 0.97**12)


def test_signups_per_month_grow() -> None:
    assert rules.monthly_signups(300, 0.03, 0) == pytest.approx(300)
    assert rules.monthly_signups(300, 0.03, 12) == pytest.approx(300 * 1.03**12)


def test_month_index_from_history_start() -> None:
    start = datetime(2025, 1, 31, tzinfo=UTC)
    assert rules.month_index(start, start) == 0
    assert rules.month_index(start, datetime(2025, 2, 27, 23, tzinfo=UTC)) == 0
    assert rules.month_index(start, datetime(2025, 2, 28, tzinfo=UTC)) == 1
    assert rules.month_index(start, datetime(2026, 1, 31, tzinfo=UTC)) == 12

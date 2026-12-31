"""Integration: invariants of a simulated history, command guards, and the 24-month volumes."""

import logging
import os
import re
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import psycopg
import pytest

from simulator import config, engine

pytestmark = pytest.mark.integration

END = datetime(2026, 6, 15, 7, tzinfo=UTC)
EVENT_DAYS = 20
SIMULATOR_DIR = Path(__file__).resolve().parents[1]


def env(dsn: str) -> dict[str, str]:
    return {"MOCKS_DSN": dsn, "SIM_HISTORY_MONTHS": "3", "SIM_EVENT_DAYS": str(EVENT_DAYS)}


@pytest.fixture(scope="module")
def history_dsn(new_db: Callable[[], str]) -> str:
    dsn = new_db()
    cfg = config.load_config(env(dsn))
    engine.init_db(cfg)
    engine.history(cfg, END)
    return dsn


def scalar(dsn: str, query: str, params: dict[str, object] | None = None) -> object:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(query, params).fetchone()
    assert row is not None
    return row[0]


# Each query counts violations; all must be 0.
INVARIANTS = {
    "charge without its subscription, or for another user": """
        SELECT count(*) FROM payment_service.payments p
        LEFT JOIN subscription_service.subscriptions s USING (subscription_id)
        WHERE s.subscription_id IS NULL OR s.user_id <> p.user_id""",
    "payment, event or product event without a user": """
        SELECT (SELECT count(*) FROM payment_service.payments p
                WHERE NOT EXISTS (SELECT 1 FROM user_service.users u WHERE u.user_id = p.user_id))
             + (SELECT count(*) FROM subscription_service.subscription_events e
                JOIN subscription_service.subscriptions s USING (subscription_id)
                WHERE e.user_id <> s.user_id)
             + (SELECT count(*) FROM product_event_service.product_events e
                WHERE NOT EXISTS (
                  SELECT 1 FROM user_service.users u WHERE u.user_id = e.user_id))""",
    "charge after canceled_at": """
        SELECT count(*) FROM payment_service.payments p
        JOIN subscription_service.subscriptions s USING (subscription_id)
        WHERE p.transaction_type = 'charge' AND p.created_at > s.canceled_at""",
    "charge after cancel_scheduled": """
        SELECT count(*) FROM subscription_service.subscription_events e
        JOIN payment_service.payments p ON p.subscription_id = e.subscription_id
        WHERE e.event_type = 'cancel_scheduled' AND p.transaction_type = 'charge'
          AND p.created_at > e.effective_at""",
    "cancel_scheduled not followed by canceled at the period end": """
        SELECT count(*) FROM subscription_service.subscription_events e
        JOIN subscription_service.subscription_events n
          ON n.subscription_id = e.subscription_id AND n.effective_at > e.effective_at
        WHERE e.event_type = 'cancel_scheduled' AND n.event_type <> 'canceled'""",
    "refund not pointing at a succeeded charge, or before it was processed": """
        SELECT count(*) FROM payment_service.payments r
        LEFT JOIN payment_service.payments c ON c.payment_id = r.original_payment_id
        WHERE r.transaction_type = 'refund' AND (c.payment_id IS NULL
          OR c.transaction_type <> 'charge' OR c.payment_status <> 'succeeded'
          OR r.created_at < c.processed_at OR r.subscription_id <> c.subscription_id)""",
    "refunds above the original charge": """
        SELECT count(*) FROM (
          SELECT c.payment_id FROM payment_service.payments c
          JOIN payment_service.payments r ON r.original_payment_id = c.payment_id
          GROUP BY c.payment_id, c.amount HAVING sum(r.amount) > c.amount) x""",
    "charge or original_payment_id on the wrong transaction type": """
        SELECT count(*) FROM payment_service.payments
        WHERE (transaction_type = 'charge') <> (original_payment_id IS NULL)""",
    "processed_at null exactly when pending": """
        SELECT count(*) FROM payment_service.payments
        WHERE (payment_status = 'pending') <> (processed_at IS NULL)""",
    "charge amount differs from plans.csv for the plan at charge time": """
        SELECT count(*) FROM payment_service.payments p
        CROSS JOIN LATERAL (
          SELECT e.plan_id, e.billing_cycle FROM subscription_service.subscription_events e
          WHERE e.subscription_id = p.subscription_id AND e.effective_at <= p.created_at
          ORDER BY e.effective_at DESC, e.event_id DESC LIMIT 1) e
        WHERE p.transaction_type = 'charge' AND p.amount <> CASE
          WHEN e.billing_cycle = 'monthly' THEN
            CASE e.plan_id WHEN 'starter' THEN 19 WHEN 'pro' THEN 49 WHEN 'business' THEN 99
              ELSE 199 END
          ELSE CASE e.plan_id WHEN 'starter' THEN 190 WHEN 'pro' THEN 490
              WHEN 'business' THEN 990 ELSE 1990 END END""",
    "more than one non-canceled subscription per user": """
        SELECT count(*) FROM (SELECT user_id FROM subscription_service.subscriptions
          WHERE subscription_status <> 'canceled' GROUP BY user_id HAVING count(*) > 1) x""",
    "two events of a subscription at the same effective_at": """
        SELECT count(*) FROM (SELECT 1 FROM subscription_service.subscription_events
          GROUP BY subscription_id, effective_at HAVING count(*) > 1) x""",
    "current state differs from the last event": """
        SELECT count(*) FROM subscription_service.subscriptions s
        CROSS JOIN LATERAL (
          SELECT * FROM subscription_service.subscription_events e
          WHERE e.subscription_id = s.subscription_id
          ORDER BY e.effective_at DESC, e.event_id DESC LIMIT 1) e
        WHERE (e.plan_id, e.billing_cycle, e.subscription_status)
          <> (s.plan_id, s.billing_cycle, s.subscription_status)""",
    "canceled_at set exactly when canceled": """
        SELECT count(*) FROM subscription_service.subscriptions
        WHERE (subscription_status = 'canceled') <> (canceled_at IS NOT NULL)""",
    "subscription without a created event": """
        SELECT count(*) FROM subscription_service.subscriptions s WHERE NOT EXISTS (
          SELECT 1 FROM subscription_service.subscription_events e
          WHERE e.subscription_id = s.subscription_id AND e.event_type = 'created')""",
    "product event before the user's first subscription": """
        SELECT count(*) FROM product_event_service.product_events p
        WHERE p.event_timestamp < (
          SELECT min(e.effective_at) FROM subscription_service.subscription_events e
          WHERE e.user_id = p.user_id AND e.event_type = 'created')""",
    "received_at before effective_at / event_timestamp": """
        SELECT (SELECT count(*) FROM subscription_service.subscription_events
                WHERE received_at < effective_at)
             + (SELECT count(*) FROM product_event_service.product_events
                WHERE received_at < event_timestamp
                   OR (received_at > event_timestamp
                       AND received_at - event_timestamp NOT BETWEEN interval '1 day'
                                                             AND interval '5 days'))""",
}


@pytest.mark.parametrize("name", INVARIANTS)
def test_invariant(history_dsn: str, name: str) -> None:
    assert scalar(history_dsn, INVARIANTS[name]) == 0


def test_event_window_and_no_future_rows(history_dsn: str) -> None:
    first = scalar(
        history_dsn, "SELECT min(event_timestamp) FROM product_event_service.product_events"
    )
    assert isinstance(first, datetime)
    assert END - timedelta(days=EVENT_DAYS) <= first < END - timedelta(days=EVENT_DAYS - 1)
    with psycopg.connect(history_dsn) as conn:
        assert engine.progress(conn) is not None
        latest = engine.progress(conn)
    assert latest is not None and END - engine.TICK <= latest < END
    future = scalar(
        history_dsn,
        """SELECT (SELECT count(*) FROM payment_service.payments
                   WHERE updated_at >= %(end)s OR processed_at >= %(end)s)
                + (SELECT count(*) FROM subscription_service.subscriptions
                   WHERE updated_at >= %(end)s)
                + (SELECT count(*) FROM product_event_service.product_events
                   WHERE received_at >= %(end)s)""",
        {"end": END},
    )
    assert future == 0


def test_every_business_path_occurs(history_dsn: str) -> None:
    with psycopg.connect(history_dsn) as conn:
        kinds = {
            k
            for (k,) in conn.execute(
                "SELECT DISTINCT event_type FROM subscription_service.subscription_events"
            )
        }
        payments = set(
            conn.execute(
                "SELECT DISTINCT transaction_type, payment_status FROM payment_service.payments"
            )
        )
        partial = conn.execute(
            """SELECT count(*) FILTER (WHERE r.amount < c.amount), count(*)
            FROM payment_service.payments r JOIN payment_service.payments c
              ON c.payment_id = r.original_payment_id"""
        ).fetchone()
        annual = conn.execute(
            "SELECT count(*) FROM payment_service.payments WHERE amount >= 190"
        ).fetchone()
    assert kinds == {
        "created",
        "plan_changed",
        "cancel_scheduled",
        "past_due",
        "recovered",
        "canceled",
    }
    assert payments >= {
        ("charge", "succeeded"),
        ("charge", "failed"),
        ("charge", "pending"),
        ("refund", "succeeded"),
    }
    assert partial is not None and partial[0] > 0 and partial[1] > partial[0]
    assert annual is not None and annual[0] > 0


def test_live_refuses_while_another_simulator_holds_the_lock(history_dsn: str) -> None:
    cfg = config.load_config(env(history_dsn))
    with psycopg.connect(history_dsn, autocommit=True) as other:
        other.execute("SELECT pg_advisory_lock(%s)", (engine.LOCK_KEY,))
        with pytest.raises(engine.LockBusy):
            engine.live_once(cfg, END + timedelta(hours=3))
        with pytest.raises(engine.LockBusy):
            engine.history(cfg, END)
    assert engine.live_once(cfg, END + timedelta(minutes=10)) == 0


def test_e2e_waits_for_the_lock_and_keeps_live_progress(new_db: Callable[[], str]) -> None:
    dsn = new_db()
    cfg = config.load_config(env(dsn))
    engine.init_db(cfg)
    engine.history(cfg, END)
    with psycopg.connect(dsn) as conn:
        before = engine.progress(conn)
    assert before is not None
    result: list[tuple[str, str, str]] = []
    with psycopg.connect(dsn, autocommit=True) as other:
        other.execute("SELECT pg_advisory_lock(%s)", (engine.LOCK_KEY,))
        worker = threading.Thread(target=lambda: result.append(engine.e2e_scenario(cfg)))
        worker.start()
        time.sleep(1)
        assert worker.is_alive()  # waiting, not writing
        other.execute("SELECT pg_advisory_unlock(%s)", (engine.LOCK_KEY,))
        worker.join(30)
    uid, sid, pid = result[0]
    with psycopg.connect(dsn) as conn:
        after = engine.progress(conn)
        row = conn.execute(
            """SELECT p.payment_status, p.amount, s.subscription_status, s.user_id
            FROM payment_service.payments p
            JOIN subscription_service.subscriptions s USING (subscription_id)
            WHERE p.payment_id = %s""",
            (pid,),
        ).fetchone()
    assert row == ("succeeded", Decimal("19.00"), "active", uid)
    assert sid.startswith("sub_")
    assert after is not None and engine.floor_hour(after) == engine.floor_hour(before)
    # The next live round runs the next hour and treats the new customer like any other.
    assert engine.live_once(cfg, END + timedelta(hours=1, minutes=1)) == 1


def test_correct_payment_updates_amount_within_refund_cap(new_db: Callable[[], str]) -> None:
    dsn = new_db()
    cfg = config.load_config(env(dsn))
    engine.init_db(cfg)
    engine.history(cfg, END)
    with psycopg.connect(dsn) as conn:
        row = conn.execute(
            """SELECT r.payment_id, r.amount, c.payment_id, c.amount, c.updated_at
            FROM payment_service.payments r
            JOIN payment_service.payments c ON c.payment_id = r.original_payment_id
            WHERE r.amount < c.amount ORDER BY r.payment_id LIMIT 1"""
        ).fetchone()
    assert row is not None
    refund_id, refunded, charge_id, charged, updated_at = row
    with pytest.raises(engine.SimulatorError, match="already refunded"):
        engine.correct_payment(cfg, charge_id, refunded - Decimal("0.01"))
    with pytest.raises(engine.SimulatorError, match="exceeds"):
        engine.correct_payment(cfg, refund_id, charged + Decimal("0.01"))
    with pytest.raises(engine.SimulatorError, match="no payment"):
        engine.correct_payment(cfg, "pay_9999999", Decimal("1"))
    engine.correct_payment(cfg, charge_id, charged + Decimal("5.00"))
    with psycopg.connect(dsn) as conn:
        new = conn.execute(
            "SELECT amount, updated_at FROM payment_service.payments WHERE payment_id = %s",
            (charge_id,),
        ).fetchone()
    assert new is not None and new[0] == charged + Decimal("5.00") and new[1] > updated_at


# --- volumes ---------------------------------------------------------------------------------

TARGETS = {
    "user_service.users": 10_000,
    "subscription_service.subscriptions": 12_000,
    "payment_service.payments": 30_000,
    "product_event_service.product_events": 200_000,
}


def test_24_month_history_meets_volume_targets(new_db: Callable[[], str]) -> None:
    dsn = new_db()
    # The shipped defaults (config.DEFAULTS), not whatever SIM_* the shell has.
    run_env = {k: v for k, v in os.environ.items() if not k.startswith("SIM_")}
    run_env.update(MOCKS_DSN=dsn, LOG_LEVEL="INFO")
    started = time.monotonic()
    for command in ("init", "history"):
        done = subprocess.run(
            [sys.executable, "-m", "simulator", command],
            cwd=SIMULATOR_DIR,
            env=run_env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert done.returncode == 0, done.stderr[-2000:]
    elapsed = time.monotonic() - started
    peak = re.search(r"peak memory (\d+) MB", done.stderr)
    assert peak is not None, done.stderr[-2000:]
    counts = {t: scalar(dsn, f"SELECT count(*) FROM {t}") for t in TARGETS}
    counts["resubscribed users"] = scalar(
        dsn,
        """SELECT count(*) FROM (SELECT user_id FROM subscription_service.subscriptions
        GROUP BY user_id HAVING count(*) > 1) x""",
    )
    logging.getLogger(__name__).warning(
        "volumes: %s; runtime %.0f s; peak memory %s MB", counts, elapsed, peak.group(1)
    )
    assert int(peak.group(1)) < 256
    assert isinstance(counts["resubscribed users"], int) and counts["resubscribed users"] > 0
    for table, target in TARGETS.items():
        count = counts[table]
        assert isinstance(count, int) and count >= target, (table, count)

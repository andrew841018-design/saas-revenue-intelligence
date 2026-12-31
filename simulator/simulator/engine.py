"""Hourly simulation (SPEC §6): one tick function for both `history` and `live`.

Determinism without a state table:
- A tick's draws come from an RNG seeded with (SIM_SEED, tick start); product events use a
  separate stream so the event window cannot shift business draws.
- Anything that happens later than the tick that decides it (subscribe delay, resubscribe,
  cancel time, pending settle time, refund) is drawn from an RNG keyed by (SIM_SEED, purpose,
  entity id). `load_state` recomputes those from the tables, so `live` continues exactly as an
  uninterrupted `history` run would.
- Every row a tick writes is stamped inside [tick start, tick end); progress is the latest such
  timestamp in the tables.
"""

import json
import logging
import math
import random
import resource
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg

from simulator import rules
from simulator.config import Config

log = logging.getLogger(__name__)

TICK = timedelta(hours=1)
DAY = 86_400
LOCK_KEY = 6_020_001  # pg advisory lock: only one simulator process writes at a time
DDL_PATH = Path(__file__).with_name("ddl.sql")
DECLINE_DAYS = 30  # SPEC §6.3: ~15% of customers have halved activity in the last 30 days
DECLINE_SHARE = 0.15
UPGRADE_SHARE = 0.60  # SPEC §6.3: 60% of plan changes are upgrades
CARD_SHARE = 0.80
COUNTRIES = (
    ("US", 0.40),
    ("GB", 0.10),
    ("DE", 0.08),
    ("CA", 0.07),
    ("IN", 0.07),
    ("BR", 0.06),
    ("FR", 0.06),
    ("AU", 0.06),
    ("JP", 0.05),
    ("TW", 0.05),
)
CHANNELS = (
    ("organic", 0.35),
    ("paid_search", 0.25),
    ("social", 0.15),
    ("referral", 0.15),
    ("partner", 0.10),
)
EVENT_TYPES = (
    ("feature_used", 0.50),
    ("report_generated", 0.20),
    ("project_created", 0.15),
    ("export_data", 0.15),
)
FEATURES = ("dashboard", "reports", "integrations", "alerts", "api")
ID_FORMAT = {"usr": 7, "sub": 7, "sev": 7, "pay": 7, "evt": 8}  # SPEC §1
ID_SOURCES = {
    "usr": "SELECT max(user_id) FROM user_service.users",
    "sub": "SELECT max(subscription_id) FROM subscription_service.subscriptions",
    "sev": "SELECT max(event_id) FROM subscription_service.subscription_events",
    "pay": "SELECT max(payment_id) FROM payment_service.payments",
    "evt": "SELECT max(event_id) FROM product_event_service.product_events",
}
SUB_COLUMNS = (
    "subscription_id, user_id, plan_id, billing_cycle, subscription_status, start_date,"
    " current_period_start, current_period_end, cancel_at_period_end, canceled_at, updated_at"
)


class SimulatorError(Exception):
    """Refused or impossible command; the message says why."""


class LockBusy(SimulatorError):
    """Another simulator process is writing."""


def floor_hour(dt: datetime) -> datetime:
    return dt.astimezone(UTC).replace(minute=0, second=0, microsecond=0)


def _rng(*parts: object) -> random.Random:
    # str seeds are hashed with sha512: stable across processes (unlike hash()).
    return random.Random(":".join(str(p) for p in parts))


def _pick(rng: random.Random, weighted: tuple[tuple[str, float], ...]) -> str:
    return rng.choices([k for k, _ in weighted], [w for _, w in weighted])[0]


def _poisson(rng: random.Random, lam: float) -> int:
    limit, k, p = math.exp(-lam), 0, rng.random()
    while p > limit:
        k += 1
        p *= rng.random()
    return k


def _keep_in_hour(at: datetime) -> datetime:
    """Subscription start times avoid hh:59:59, so `renewal + 1 s` (charge after a plan
    change) stays in the renewal's tick."""
    return at - timedelta(seconds=1) if (at.minute, at.second) == (59, 59) else at


# --- decisions keyed by entity (recomputable from the tables) --------------------------------


def _subscribe_at(cfg: Config, user_id: str, signed_up: datetime) -> datetime | None:
    r = _rng(cfg.seed, "subscribe", user_id)
    if r.random() >= cfg.subscribe_rate:
        return None
    return _keep_in_hour(signed_up + timedelta(seconds=r.randint(60, 14 * DAY)))


def _resubscribe_at(cfg: Config, subscription_id: str, canceled_at: datetime) -> datetime | None:
    r = _rng(cfg.seed, "resubscribe", subscription_id)
    if r.random() >= cfg.resubscribe_rate:
        return None
    return _keep_in_hour(canceled_at + timedelta(seconds=r.randint(DAY, 90 * DAY)))


def _cancel_at(cfg: Config, sub: rules.Sub) -> datetime | None:
    start, end = sub.current_period_start, sub.current_period_end
    r = _rng(cfg.seed, "cancel", sub.subscription_id, start.isoformat())
    if r.random() >= rules.cancel_probability(cfg.cancel_rate, sub.billing_cycle):
        return None
    return start + timedelta(seconds=r.randint(2, int((end - start).total_seconds()) - 2))


def _settle_at(cfg: Config, payment_id: str, created_at: datetime) -> datetime:
    return created_at + timedelta(hours=_rng(cfg.seed, "settle", payment_id).randint(24, 72))


def _refund_plan(
    cfg: Config, payment_id: str, processed_at: datetime
) -> tuple[datetime, bool] | None:
    r = _rng(cfg.seed, "refund", payment_id)
    if r.random() >= cfg.refund_rate:
        return None
    at = processed_at + timedelta(seconds=r.randint(DAY, 30 * DAY))
    return at, r.random() < cfg.partial_refund_share


@dataclass(frozen=True)
class Traits:
    sessions_per_week: int
    declining: bool
    payment_method: str


def _traits(cfg: Config, user_id: str) -> Traits:
    r = _rng(cfg.seed, "user", user_id)
    return Traits(
        sessions_per_week=r.randint(1, 7),
        declining=r.random() < DECLINE_SHARE,
        payment_method="card" if r.random() < CARD_SHARE else "bank_transfer",
    )


# --- state -----------------------------------------------------------------------------------


@dataclass
class Charge:
    """A charge that still has something scheduled: settling (pending) or a refund."""

    payment_id: str
    user_id: str
    subscription_id: str
    amount: Decimal
    payment_method: str
    pending: bool
    refunded: Decimal = Decimal("0")


@dataclass
class State:
    history_start: datetime  # month index 0 for signup growth
    next_id: dict[str, int]
    subs: dict[str, rules.Sub] = field(default_factory=dict)  # not canceled
    live_by_user: dict[str, str] = field(default_factory=dict)
    charges: dict[str, Charge] = field(default_factory=dict)
    traits: dict[str, Traits] = field(default_factory=dict)
    # tick start -> kind -> [(at, key, extra)]
    due: dict[datetime, dict[str, list[tuple[datetime, str, Any]]]] = field(default_factory=dict)

    @classmethod
    def empty(cls, history_start: datetime) -> "State":
        return cls(history_start=history_start, next_id=dict.fromkeys(ID_FORMAT, 0))

    def new_id(self, kind: str) -> str:
        self.next_id[kind] += 1
        return f"{kind}_{self.next_id[kind]:0{ID_FORMAT[kind]}d}"

    def schedule(self, kind: str, at: datetime, key: str, extra: Any, not_before: datetime) -> bool:
        """Queue something for the tick containing `at`; dropped if that tick has passed."""
        hour = floor_hour(at)
        if hour < not_before:
            return False
        self.due.setdefault(hour, {}).setdefault(kind, []).append((at, key, extra))
        return True

    def due_items(self, hour: datetime, kind: str) -> list[tuple[datetime, str, Any]]:
        return sorted(self.due.get(hour, {}).get(kind, []), key=lambda i: (i[0], i[1]))

    def user_traits(self, cfg: Config, user_id: str) -> Traits:
        if user_id not in self.traits:
            self.traits[user_id] = _traits(cfg, user_id)
        return self.traits[user_id]


def _plan_next(cfg: Config, state: State, sub: rules.Sub, not_before: datetime) -> None:
    """Queue what happens next to a subscription in its current state."""
    sid = sub.subscription_id
    if sub.subscription_status == "canceled":
        assert sub.canceled_at is not None
        at = _resubscribe_at(cfg, sid, sub.canceled_at)
        if at is not None:
            state.schedule("subscribe", at, sub.user_id, None, not_before)
    elif sub.subscription_status == "past_due":
        assert sub.next_retry_at is not None
        state.schedule("retry", sub.next_retry_at, sid, None, not_before)
    else:
        state.schedule("renew", sub.current_period_end, sid, None, not_before)
        if not sub.cancel_at_period_end:
            at = _cancel_at(cfg, sub)
            if at is not None:
                state.schedule("cancel", at, sid, sub.current_period_start, not_before)


def _plan_refund(
    cfg: Config, state: State, charge: Charge, processed_at: datetime, not_before: datetime
) -> None:
    plan = _refund_plan(cfg, charge.payment_id, processed_at)
    if plan is not None and state.schedule(
        "refund", plan[0], charge.payment_id, plan[1], not_before
    ):
        state.charges[charge.payment_id] = charge


@dataclass
class Batch:
    """Rows produced by ticks, written in one transaction by `flush`."""

    users: list[tuple[Any, ...]] = field(default_factory=list)
    subscriptions: dict[str, rules.Sub] = field(default_factory=dict)  # latest state
    subscription_events: list[tuple[Any, ...]] = field(default_factory=list)
    payments: list[tuple[Any, ...]] = field(default_factory=list)
    settled: list[tuple[str, datetime]] = field(default_factory=list)
    product_events: list[tuple[Any, ...]] = field(default_factory=list)

    def counts(self) -> str:
        return (
            f"users={len(self.users)} subscriptions={len(self.subscriptions)}"
            f" subscription_events={len(self.subscription_events)}"
            f" payments={len(self.payments)} settled={len(self.settled)}"
            f" product_events={len(self.product_events)}"
        )


# --- tick ------------------------------------------------------------------------------------


class _Tick:
    def __init__(
        self, cfg: Config, state: State, batch: Batch, t: datetime, run_end: datetime
    ) -> None:
        self.cfg, self.state, self.batch, self.t, self.run_end = cfg, state, batch, t, run_end
        self.rng = _rng(cfg.seed, "tick", t.isoformat())

    def run(self) -> None:
        self.signups()  # SPEC §6.4 rule 1
        self.subscribe()  # 2
        self.renewals_and_retries()  # 3
        self.scheduled_cancels()  # 4
        self.settle_pending()  # 5
        self.refunds()  # 6
        self.product_events()  # 7
        self.state.due.pop(self.t, None)

    # helpers

    def put(self, sub: rules.Sub, event_type: str | None, at: datetime) -> None:
        """Store the new state, write its event, and queue what comes next if it changed."""
        state, sid = self.state, sub.subscription_id
        old = state.subs.get(sid)
        self.batch.subscriptions[sid] = sub
        if event_type is not None:
            self.batch.subscription_events.append(
                (
                    state.new_id("sev"),
                    sid,
                    sub.user_id,
                    event_type,
                    sub.plan_id,
                    sub.billing_cycle,
                    sub.subscription_status,
                    at,
                    at,
                )
            )
        if sub.subscription_status == "canceled":
            state.subs.pop(sid, None)
            state.live_by_user.pop(sub.user_id, None)
        else:
            state.subs[sid] = sub
            state.live_by_user[sub.user_id] = sid
        if (
            old is None
            or old.subscription_status != sub.subscription_status
            or old.current_period_start != sub.current_period_start
            or old.next_retry_at != sub.next_retry_at
        ):
            _plan_next(self.cfg, state, sub, self.t)

    def charge(self, sub: rules.Sub, at: datetime, ok: bool) -> None:
        """Charge row. Only successful charges may be delayed (pending, settled 1-3 days later);
        the subscription moves on at charge time either way."""
        cfg, state = self.cfg, self.state
        amount = rules.charge_amount(cfg.prices, sub.plan_id, sub.billing_cycle)
        method = state.user_traits(cfg, sub.user_id).payment_method
        pid = state.new_id("pay")
        pending = ok and self.rng.random() < cfg.payment_delay_rate
        status = "pending" if pending else "succeeded" if ok else "failed"
        processed = None if pending else at
        self.batch.payments.append(
            (
                pid,
                sub.user_id,
                sub.subscription_id,
                None,
                "charge",
                amount,
                "USD",
                status,
                method,
                at,
                processed,
                at,
            )
        )
        charge = Charge(pid, sub.user_id, sub.subscription_id, amount, method, pending)
        if pending:
            state.charges[pid] = charge
            state.schedule("settle", _settle_at(cfg, pid, at), pid, None, self.t)
        elif ok:
            _plan_refund(cfg, state, charge, at, self.t)

    # rules

    def signups(self) -> None:
        cfg, state, rng, t = self.cfg, self.state, self.rng, self.t
        month = rules.month_index(state.history_start, t)
        month_start = rules.add_months(state.history_start, month)
        month_hours = (rules.add_months(state.history_start, month + 1) - month_start) / TICK
        lam = rules.monthly_signups(cfg.signups_first_month, cfg.signup_growth, month)
        count = _poisson(rng, lam / month_hours)
        for offset in sorted(rng.randint(0, 3598) for _ in range(count)):
            at = t + timedelta(seconds=offset)
            uid = state.new_id("usr")
            self.batch.users.append(
                (
                    uid,
                    f"user{uid[4:]}@example.test",
                    at.date(),
                    _pick(rng, COUNTRIES),
                    _pick(rng, CHANNELS),
                    "active",
                    at,
                    at,
                )
            )
            subscribe_at = _subscribe_at(cfg, uid, at)
            if subscribe_at is not None:
                state.schedule("subscribe", subscribe_at, uid, None, t)

    def subscribe(self) -> None:
        cfg, state, rng = self.cfg, self.state, self.rng
        for at, uid, _ in state.due_items(self.t, "subscribe"):
            if uid in state.live_by_user:
                continue
            plan = _pick(rng, cfg.plan_mix)
            cycle = "annual" if rng.random() < cfg.annual_share else "monthly"
            sub = rules.new_subscription(state.new_id("sub"), uid, plan, cycle, at)
            self.put(sub, "created", at)
            self.charge(sub, at, ok=True)  # first charge: rule 2 has no failure path

    def renewals_and_retries(self) -> None:
        cfg, state, rng = self.cfg, self.state, self.rng
        items = [(at, sid, "renew") for at, sid, _ in state.due_items(self.t, "renew")]
        items += [(at, sid, "retry") for at, sid, _ in state.due_items(self.t, "retry")]
        for at, sid, kind in sorted(items):
            sub = state.subs.get(sid)
            if sub is None:
                continue
            if kind == "retry":
                if sub.subscription_status != "past_due" or sub.next_retry_at != at:
                    continue
                ok = rng.random() < cfg.payment_success_rate
                self.charge(sub, at, ok)
                sub, event = rules.retry_charged(sub, at, ok)
                self.put(sub, event, at)
                continue
            if sub.subscription_status != "active" or sub.current_period_end != at:
                continue
            if sub.cancel_at_period_end:
                self.put(rules.end_scheduled_cancel(sub, at), "canceled", at)
                continue
            charge_at = at
            if rng.random() < cfg.plan_change_rate:
                step = rules.plan_step(sub.plan_id, sub.billing_cycle, rng.random() < UPGRADE_SHARE)
                if step is not None:
                    sub = rules.change_plan(sub, step[0], step[1], at)
                    self.put(sub, "plan_changed", at)
                    charge_at = at + timedelta(seconds=1)  # keeps effective_at increasing
            ok = rng.random() < cfg.payment_success_rate
            self.charge(sub, charge_at, ok)
            sub, event = rules.renewal_charged(sub, charge_at, ok)
            self.put(sub, event, charge_at)

    def scheduled_cancels(self) -> None:
        for at, sid, period_start in self.state.due_items(self.t, "cancel"):
            sub = self.state.subs.get(sid)
            if (
                sub is None
                or not rules.charge_due(sub)
                or sub.current_period_start != period_start
                or at <= sub.updated_at
            ):
                continue
            self.put(rules.schedule_cancel(sub, at), "cancel_scheduled", at)

    def settle_pending(self) -> None:
        state = self.state
        for at, pid, _ in state.due_items(self.t, "settle"):
            charge = state.charges.pop(pid, None)
            if charge is None or not charge.pending:
                continue
            self.batch.settled.append((pid, at))
            charge.pending = False
            _plan_refund(self.cfg, state, charge, at, self.t)

    def refunds(self) -> None:
        state = self.state
        for at, pid, partial in state.due_items(self.t, "refund"):
            charge = state.charges.pop(pid, None)
            if charge is None:
                continue
            amount = rules.refund_amount(charge.amount, charge.refunded, partial)
            if amount <= 0:
                continue
            self.batch.payments.append(
                (
                    state.new_id("pay"),
                    charge.user_id,
                    charge.subscription_id,
                    pid,
                    "refund",
                    amount,
                    "USD",
                    "succeeded",
                    charge.payment_method,
                    at,
                    at,
                    at,
                )
            )

    def product_events(self) -> None:
        cfg, state, t = self.cfg, self.state, self.t
        window_start = self.run_end - timedelta(days=cfg.event_days)
        if t < window_start:
            return
        rng = _rng(cfg.seed, "events", t.isoformat())
        declining_now = t >= self.run_end - timedelta(days=DECLINE_DAYS)
        for uid in sorted(state.live_by_user):
            traits = state.user_traits(cfg, uid)
            rate = traits.sessions_per_week / 168
            if traits.declining and declining_now:
                rate /= 2
            if rng.random() >= rate:
                continue
            count = rng.randint(2, 6)
            received = t + timedelta(seconds=rng.randint(0, 2880))
            session_id = f"ses_{rng.getrandbits(64):016x}"
            sub = state.subs[state.live_by_user[uid]]
            subscribed = datetime.combine(sub.start_date, sub.current_period_end.timetz())
            if received < subscribed:  # subscribed later in this tick
                continue
            lag = timedelta(0)
            if rng.random() < cfg.event_delay_rate:
                # A late-arriving session: received now, happened 1-5 days ago (while
                # subscribed and inside the event window), else on time.
                late = timedelta(seconds=rng.randint(DAY, 5 * DAY))
                if received - late >= max(window_start, subscribed):
                    lag = late
            for i in range(count):
                event_type = "login" if i == 0 else _pick(rng, EVENT_TYPES)
                props = {"feature": rng.choice(FEATURES)} if event_type == "feature_used" else {}
                self.batch.product_events.append(
                    (
                        state.new_id("evt"),
                        uid,
                        event_type,
                        received - lag,
                        session_id,
                        json.dumps(props),
                        received,
                    )
                )
                received += timedelta(seconds=rng.randint(10, 120))


def tick(cfg: Config, state: State, batch: Batch, t: datetime, run_end: datetime) -> None:
    """Simulate [t, t + 1 h). `run_end` is where this run stops (now, or history's end); the
    product-event window and the activity decline are measured back from it."""
    _Tick(cfg, state, batch, t, run_end).run()


# --- database --------------------------------------------------------------------------------


def connect(cfg: Config) -> psycopg.Connection[Any]:
    if not cfg.dsn:
        raise SimulatorError("MOCKS_DSN is not set")
    conn = psycopg.connect(cfg.dsn, autocommit=True)
    conn.execute("SET TIME ZONE 'UTC'")
    return conn


@contextmanager
def _lock(conn: psycopg.Connection[Any], wait: bool) -> Iterator[None]:
    if wait:
        conn.execute("SELECT pg_advisory_lock(%s)", (LOCK_KEY,))
    else:
        row = conn.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_KEY,)).fetchone()
        if not row or not row[0]:
            raise LockBusy("another simulator is writing to this database")
    try:
        yield
    finally:
        conn.execute("SELECT pg_advisory_unlock(%s)", (LOCK_KEY,))


def init_db(cfg: Config) -> None:
    with connect(cfg) as conn:
        conn.execute(DDL_PATH.read_bytes())
    log.info("init: mocks schemas and tables ready")


def is_empty(conn: psycopg.Connection[Any]) -> bool:
    for query in ID_SOURCES.values():
        row = conn.execute(query).fetchone()
        if row and row[0] is not None:
            return False
    return True


def _load_next_ids(conn: psycopg.Connection[Any]) -> dict[str, int]:
    ids = {}
    for kind, query in ID_SOURCES.items():
        row = conn.execute(query).fetchone()
        ids[kind] = int(row[0].split("_")[1]) if row and row[0] else 0
    return ids


def progress(conn: psycopg.Connection[Any]) -> datetime | None:
    """Latest tick-stamped timestamp (never updated_at: correct-payment moves that)."""
    row = conn.execute(
        """SELECT greatest(
            (SELECT max(created_at) FROM user_service.users),
            (SELECT max(received_at) FROM subscription_service.subscription_events),
            (SELECT max(created_at) FROM payment_service.payments),
            (SELECT max(processed_at) FROM payment_service.payments),
            (SELECT max(received_at) FROM product_event_service.product_events))"""
    ).fetchone()
    return row[0] if row else None


def load_state(conn: psycopg.Connection[Any], cfg: Config, at: datetime) -> State:
    """Rebuild the in-memory state as of tick start `at` from the tables."""
    row = conn.execute("SELECT min(signup_date) FROM user_service.users").fetchone()
    if not row or row[0] is None:
        raise SimulatorError("tables are empty; run history first")
    state = State(
        history_start=datetime.combine(row[0], datetime.min.time(), UTC),
        next_id=_load_next_ids(conn),
    )
    retries = {
        sid: (count - 1, last + rules.RETRY_INTERVAL)
        for sid, count, last in conn.execute(
            """SELECT p.subscription_id, count(*), max(p.created_at)
            FROM payment_service.payments p
            JOIN subscription_service.subscriptions s USING (subscription_id)
            WHERE s.subscription_status = 'past_due' AND p.transaction_type = 'charge'
              AND p.payment_status = 'failed' AND p.created_at >= s.current_period_end
            GROUP BY p.subscription_id"""
        )
    }
    for r in conn.execute(
        f"SELECT {SUB_COLUMNS} FROM subscription_service.subscriptions"
        " WHERE subscription_status <> 'canceled' ORDER BY subscription_id"
    ):
        sub = rules.Sub(*r)
        if sub.subscription_status == "past_due":
            count, next_retry = retries[sub.subscription_id]
            sub = replace(sub, retries=count, next_retry_at=next_retry)
        state.subs[sub.subscription_id] = sub
        state.live_by_user[sub.user_id] = sub.subscription_id
        _plan_next(cfg, state, sub, at)
    # Latest subscription per user, canceled recently: a resubscribe may still be due.
    for r in conn.execute(
        f"""SELECT {SUB_COLUMNS} FROM (
              SELECT DISTINCT ON (user_id) * FROM subscription_service.subscriptions
              ORDER BY user_id, subscription_id DESC) latest
            WHERE subscription_status = 'canceled' AND canceled_at >= %s""",
        (at - timedelta(days=91),),
    ):
        _plan_next(cfg, state, rules.Sub(*r), at)
    for uid, created_at in conn.execute(
        """SELECT user_id, created_at FROM user_service.users u
        WHERE created_at >= %s AND NOT EXISTS (
            SELECT 1 FROM subscription_service.subscriptions s WHERE s.user_id = u.user_id)""",
        (at - timedelta(days=15),),
    ):
        subscribe_at = _subscribe_at(cfg, uid, created_at)
        if subscribe_at is not None:
            state.schedule("subscribe", subscribe_at, uid, None, at)
    for pid, uid, sid, amount, method, created_at, processed_at, status, refunded in conn.execute(
        """WITH refunds AS (
            SELECT original_payment_id, sum(amount) AS refunded FROM payment_service.payments
            WHERE transaction_type = 'refund' GROUP BY original_payment_id)
        SELECT p.payment_id, p.user_id, p.subscription_id, p.amount, p.payment_method,
               p.created_at, p.processed_at, p.payment_status, coalesce(r.refunded, 0)
        FROM payment_service.payments p
        LEFT JOIN refunds r ON r.original_payment_id = p.payment_id
        WHERE p.transaction_type = 'charge'
          AND (p.payment_status = 'pending'
               OR (p.payment_status = 'succeeded' AND p.processed_at >= %s))""",
        (at - timedelta(days=31),),
    ):
        charge = Charge(pid, uid, sid, amount, method, status == "pending", refunded)
        if charge.pending:
            state.charges[pid] = charge
            state.schedule("settle", _settle_at(cfg, pid, created_at), pid, None, at)
        else:
            _plan_refund(cfg, state, charge, processed_at, at)
    return state


def flush(conn: psycopg.Connection[Any], batch: Batch) -> None:
    """Write a batch in one transaction (parents before children for the foreign keys)."""
    with conn.transaction(), conn.cursor() as cur:
        _copy(
            cur,
            "user_service.users (user_id, email, signup_date, country,"
            " acquisition_channel, account_status, created_at, updated_at)",
            batch.users,
        )
        cur.executemany(
            f"""INSERT INTO subscription_service.subscriptions ({SUB_COLUMNS})
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (subscription_id) DO UPDATE SET
              plan_id = EXCLUDED.plan_id, billing_cycle = EXCLUDED.billing_cycle,
              subscription_status = EXCLUDED.subscription_status,
              current_period_start = EXCLUDED.current_period_start,
              current_period_end = EXCLUDED.current_period_end,
              cancel_at_period_end = EXCLUDED.cancel_at_period_end,
              canceled_at = EXCLUDED.canceled_at, updated_at = EXCLUDED.updated_at""",
            [
                (
                    s.subscription_id,
                    s.user_id,
                    s.plan_id,
                    s.billing_cycle,
                    s.subscription_status,
                    s.start_date,
                    s.current_period_start,
                    s.current_period_end,
                    s.cancel_at_period_end,
                    s.canceled_at,
                    s.updated_at,
                )
                for _, s in sorted(batch.subscriptions.items())
            ],
        )
        _copy(
            cur,
            "subscription_service.subscription_events (event_id, subscription_id,"
            " user_id, event_type, plan_id, billing_cycle, subscription_status, effective_at,"
            " received_at)",
            batch.subscription_events,
        )
        _copy(
            cur,
            "payment_service.payments (payment_id, user_id, subscription_id,"
            " original_payment_id, transaction_type, amount, currency, payment_status,"
            " payment_method, created_at, processed_at, updated_at)",
            batch.payments,
        )
        cur.executemany(
            """UPDATE payment_service.payments
            SET payment_status = 'succeeded', processed_at = %(at)s,
                updated_at = greatest(updated_at, %(at)s)
            WHERE payment_id = %(pid)s AND payment_status = 'pending'""",
            [{"pid": pid, "at": at} for pid, at in batch.settled],
        )
        _copy(
            cur,
            "product_event_service.product_events (event_id, user_id, event_type,"
            " event_timestamp, session_id, properties, received_at)",
            batch.product_events,
        )


def _copy(cur: psycopg.Cursor[Any], target: str, rows: list[tuple[Any, ...]]) -> None:
    if not rows:
        return
    with cur.copy(f"COPY {target} FROM STDIN") as copy:
        for row in rows:
            copy.write_row(row)


def run(
    conn: psycopg.Connection[Any], cfg: Config, state: State, start: datetime, end: datetime
) -> int:
    """Simulate ticks [start, end), one transaction per UTC day. Returns the tick count."""
    batch, batch_start, t, ticks = Batch(), start, start, 0
    while t < end:
        tick(cfg, state, batch, t, end)
        t += TICK
        ticks += 1
        if t.hour == 0 or t >= end:
            flush(conn, batch)
            log.info("simulated %s to %s: %s", batch_start, t, batch.counts())
            batch, batch_start = Batch(), t
    return ticks


def peak_memory_mb() -> float:
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak / 2**20 if sys.platform == "darwin" else peak / 2**10  # bytes vs KiB


# --- commands --------------------------------------------------------------------------------


def history(cfg: Config, end_at: datetime | None = None) -> None:
    """From SIM_HISTORY_MONTHS months before `end_at` (default now), from midnight UTC, up to
    the last completed hour. Refuses if any table has rows."""
    end = floor_hour(end_at or datetime.now(UTC))
    start = rules.add_months(end.replace(hour=0), -cfg.history_months)
    started = time.monotonic()
    with connect(cfg) as conn, _lock(conn, wait=False):
        if not is_empty(conn):
            raise SimulatorError("mocks tables are not empty; history refuses to run")
        ticks = run(conn, cfg, State.empty(start), start, end)
    log.info(
        "history done: %s..%s, %d ticks in %.1f s, peak memory %.0f MB",
        start,
        end,
        ticks,
        time.monotonic() - started,
        peak_memory_mb(),
    )


def live_once(cfg: Config, now: datetime | None = None) -> int:
    """Run every completed hour since the last one in the tables. Returns ticks run."""
    end = floor_hour(now or datetime.now(UTC))
    with connect(cfg) as conn, _lock(conn, wait=False):
        last = progress(conn)
        if last is None:
            raise SimulatorError("mocks tables are empty; run history first")
        start = floor_hour(last) + TICK
        if start >= end:
            return 0
        return run(conn, cfg, load_state(conn, cfg, start), start, end)


def e2e_scenario(cfg: Config, now: datetime | None = None) -> tuple[str, str, str]:
    """One user -> monthly starter subscription -> successful charge, stamped inside the last
    simulated hour so that live does not skip the current one."""
    with connect(cfg) as conn, _lock(conn, wait=True):
        last = progress(conn)
        if last is None:
            at = _keep_in_hour((now or datetime.now(UTC)).replace(microsecond=0))
        else:
            at = floor_hour(last) + TICK - timedelta(seconds=2)
        state = State(history_start=at, next_id=_load_next_ids(conn))
        batch = Batch()
        uid, sid, pid = state.new_id("usr"), state.new_id("sub"), state.new_id("pay")
        batch.users.append(
            (uid, f"user{uid[4:]}@example.test", at.date(), "US", "organic", "active", at, at)
        )
        sub = rules.new_subscription(sid, uid, "starter", "monthly", at)
        batch.subscriptions[sid] = sub
        batch.subscription_events.append(
            (state.new_id("sev"), sid, uid, "created", "starter", "monthly", "active", at, at)
        )
        batch.payments.append(
            (
                pid,
                uid,
                sid,
                None,
                "charge",
                rules.charge_amount(cfg.prices, "starter", "monthly"),
                "USD",
                "succeeded",
                "card",
                at,
                at,
                at,
            )
        )
        flush(conn, batch)
    log.info("e2e-scenario: user_id=%s subscription_id=%s payment_id=%s at=%s", uid, sid, pid, at)
    return uid, sid, pid


def correct_payment(cfg: Config, payment_id: str, amount: Decimal) -> None:
    """Historical correction: change a past payment's amount and bump updated_at. Keeps refunds
    within their original charge."""
    if amount <= 0:
        raise SimulatorError("amount must be > 0")
    with connect(cfg) as conn, _lock(conn, wait=True), conn.transaction():
        row = conn.execute(
            """SELECT transaction_type, original_payment_id, amount
            FROM payment_service.payments WHERE payment_id = %s FOR UPDATE""",
            (payment_id,),
        ).fetchone()
        if row is None:
            raise SimulatorError(f"no payment {payment_id}")
        kind, original_id, old_amount = row
        charge_id = payment_id if kind == "charge" else original_id
        sums = conn.execute(
            """SELECT c.amount, coalesce(sum(r.amount) FILTER (WHERE r.payment_id <> %s), 0)
            FROM payment_service.payments c
            LEFT JOIN payment_service.payments r ON r.original_payment_id = c.payment_id
            WHERE c.payment_id = %s GROUP BY c.amount""",
            (payment_id, charge_id),
        ).fetchone()
        assert sums is not None
        charge_amount, other_refunds = sums
        if kind == "charge" and amount < other_refunds:
            raise SimulatorError(f"{payment_id}: {other_refunds} already refunded")
        if kind == "refund" and amount > charge_amount - other_refunds:
            raise SimulatorError(f"{payment_id}: exceeds what is left of {charge_id}")
        conn.execute(
            """UPDATE payment_service.payments
            SET amount = %s, updated_at = greatest(clock_timestamp(), updated_at)
            WHERE payment_id = %s""",
            (amount, payment_id),
        )
    log.info("correct-payment: %s amount %s -> %s", payment_id, old_amount, amount)

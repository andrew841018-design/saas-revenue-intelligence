"""Same seed + same range -> identical rows (SPEC §6.2), and live continues exactly like
history would have."""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import psycopg
import pytest

from simulator import config, engine, rules
from tests.conftest import TABLES, table_hash

START = datetime(2026, 1, 1, tzinfo=UTC)


def simulate(cfg: config.Config, hours: int, run_end: datetime) -> engine.Batch:
    state = engine.State.empty(START)
    batch = engine.Batch()
    for i in range(hours):
        engine.tick(cfg, state, batch, START + timedelta(hours=i), run_end)
    return batch


def rows(batch: engine.Batch) -> tuple[object, ...]:
    return (
        batch.users,
        sorted(batch.subscriptions.items()),
        batch.subscription_events,
        batch.payments,
        batch.settled,
        batch.product_events,
    )


def test_tick_rng_is_reproducible() -> None:
    cfg = config.load_config({})
    end = START + timedelta(days=40)
    a = simulate(cfg, 40 * 24, end)
    b = simulate(cfg, 40 * 24, end)
    assert len(a.users) > 300
    assert len(a.payments) > 100
    assert len(a.product_events) > 1000
    assert rows(a) == rows(b)
    other = simulate(config.load_config({"SIM_SEED": "7"}), 40 * 24, end)
    assert rows(other) != rows(a)


def test_product_events_only_in_window_and_received_after_timestamp() -> None:
    cfg = config.load_config({"SIM_EVENT_DAYS": "5", "SIM_EVENT_DELAY_RATE": "0.5"})
    end = START + timedelta(days=30)
    batch = simulate(cfg, 30 * 24, end)
    window = end - timedelta(days=5)
    assert batch.product_events
    delayed = 0
    for row in batch.product_events:
        event_timestamp, received_at = row[3], row[6]
        assert isinstance(event_timestamp, datetime) and isinstance(received_at, datetime)
        assert window <= event_timestamp <= received_at < end
        if received_at > event_timestamp:
            delayed += 1
            assert timedelta(days=1) <= received_at - event_timestamp <= timedelta(days=5)
    assert delayed > 0


def test_every_row_stays_inside_its_tick() -> None:
    """Progress is read back from the latest timestamps, so a tick may not write later ones."""
    cfg = config.load_config({})
    state = engine.State.empty(START)
    end = START + timedelta(days=60)
    for i in range(60 * 24):
        t = START + timedelta(hours=i)
        batch = engine.Batch()
        engine.tick(cfg, state, batch, t, end)
        for stamp in timestamps(batch):
            assert t <= stamp < t + engine.TICK
        for sub in batch.subscriptions.values():  # unchanged by a failed retry, never later
            assert sub.updated_at < t + engine.TICK


def timestamps(batch: engine.Batch) -> list[datetime]:
    found: list[datetime] = [at for _, at in batch.settled]
    for table in (batch.users, batch.subscription_events, batch.payments):
        found += [v for row in table for v in row if isinstance(v, datetime)]
    found += [row[6] for row in batch.product_events if isinstance(row[6], datetime)]
    return found


# --- integration -----------------------------------------------------------------------------

HISTORY_END = datetime(2026, 6, 15, 7, tzinfo=UTC)


def env(dsn: str) -> dict[str, str]:
    return {"MOCKS_DSN": dsn, "SIM_HISTORY_MONTHS": "3", "SIM_EVENT_DAYS": "20"}


@pytest.mark.integration
def test_two_history_runs_are_identical(new_db: Callable[[], str]) -> None:
    dsns = [new_db(), new_db()]
    for dsn in dsns:
        cfg = config.load_config(env(dsn))
        engine.init_db(cfg)
        engine.history(cfg, HISTORY_END)
    for table in TABLES:
        assert table_hash(dsns[0], table) == table_hash(dsns[1], table), table


@pytest.mark.integration
def test_live_continues_exactly_like_history(new_db: Callable[[], str]) -> None:
    """history(A..C) == history(A..B) + several live rounds (B..C), each reloading its state
    from the tables. Product events are compared where both runs generate the same ones: the
    event window and late-session backdating are measured from each run's end, and event ids
    differ because the earlier history run's window started earlier."""
    full, split = new_db(), new_db()
    split_at = HISTORY_END - timedelta(days=25, hours=5)
    for dsn in (full, split):
        engine.init_db(config.load_config(env(dsn)))
    engine.history(config.load_config(env(full)), HISTORY_END)
    split_cfg = config.load_config(env(split))
    # history() derives its start from its end; run the same start up to split_at instead.
    start = rules.add_months(HISTORY_END.replace(hour=0), -3)
    with engine.connect(split_cfg) as conn:
        engine.run(conn, split_cfg, engine.State.empty(start), start, split_at)
    now = split_at + timedelta(minutes=30)
    while now < HISTORY_END:
        engine.live_once(split_cfg, now)
        now += timedelta(days=3, hours=7, minutes=11)
    engine.live_once(split_cfg, HISTORY_END + timedelta(minutes=59))
    for table in TABLES:
        if table.startswith("product_event_service"):
            continue
        assert table_hash(full, table) == table_hash(split, table), table
    since = f"received_at >= '{(HISTORY_END - timedelta(days=15)).isoformat()}'"
    events = "product_event_service.product_events"
    full_events = table_hash(full, events, since, exclude=("event_id",))
    assert full_events == table_hash(split, events, since, exclude=("event_id",))
    assert not full_events.startswith("0:")
    with psycopg.connect(split) as conn:
        kinds = conn.execute(
            "SELECT DISTINCT event_type FROM subscription_service.subscription_events"
            " WHERE effective_at >= %s",
            (split_at,),
        ).fetchall()
    assert {k for (k,) in kinds} >= {"created", "cancel_scheduled", "canceled", "past_due"}


@pytest.mark.integration
def test_live_rerun_adds_nothing(new_db: Callable[[], str]) -> None:
    dsn = new_db()
    cfg = config.load_config(env(dsn))
    engine.init_db(cfg)
    engine.history(cfg, HISTORY_END)
    before = {t: table_hash(dsn, t) for t in TABLES}
    engine.live_once(cfg, HISTORY_END + timedelta(minutes=59))  # current hour not complete
    assert {t: table_hash(dsn, t) for t in TABLES} == before


@pytest.mark.integration
def test_history_refuses_non_empty_tables(new_db: Callable[[], str]) -> None:
    dsn = new_db()
    cfg = config.load_config(env(dsn))
    engine.init_db(cfg)
    engine.init_db(cfg)  # re-runnable
    engine.e2e_scenario(cfg, datetime(2026, 6, 1, tzinfo=UTC))
    with pytest.raises(engine.SimulatorError, match="not empty"):
        engine.history(cfg, HISTORY_END)
    with psycopg.connect(dsn) as conn:
        row = conn.execute("SELECT count(*) FROM user_service.users").fetchone()
    assert row == (1,)


def _comparable(state: engine.State) -> dict[str, object]:
    due = {
        hour: {kind: sorted(items, key=lambda i: (i[0], i[1])) for kind, items in kinds.items()}
        for hour, kinds in state.due.items()
    }
    return {
        "history_start": state.history_start,
        "next_id": state.next_id,
        "subs": state.subs,
        "live_by_user": state.live_by_user,
        "charges": state.charges,
        "due": {h: {k: v for k, v in kinds.items() if v} for h, kinds in due.items()},
    }


@pytest.mark.integration
def test_loaded_state_equals_in_memory_state(new_db: Callable[[], str]) -> None:
    """At several tick boundaries, `load_state` from the tables rebuilds exactly the state an
    uninterrupted run holds in memory (retry counts, scheduled cancels, resubscribes, pending
    settles, refunds, ...)."""
    dsn = new_db()
    cfg = config.load_config(env(dsn))
    engine.init_db(cfg)
    start = rules.add_months(HISTORY_END.replace(hour=0), -3)
    state = engine.State.empty(start)
    checked = 0
    with engine.connect(cfg) as conn:
        at = start
        while at < HISTORY_END:
            stop = min(at + timedelta(days=6, hours=13), HISTORY_END)
            engine.run(conn, cfg, state, at, stop)
            at = stop
            assert _comparable(engine.load_state(conn, cfg, at)) == _comparable(state), at
            checked += 1
    assert checked > 10
    past_due = [s for s in state.subs.values() if s.subscription_status == "past_due"]
    assert past_due  # the comparison covered retry bookkeeping

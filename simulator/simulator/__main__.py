"""`python -m simulator <command>` (SPEC §6.1). Without a command (the container default):
init, history if the tables are empty, then live."""

import argparse
import logging
import os
import sys
import time
from datetime import UTC, datetime
from decimal import Decimal

import psycopg

from simulator import engine
from simulator.config import Config, load_config

log = logging.getLogger("simulator")
LIVE_INTERVAL_SECONDS = 60


def _utc(text: str) -> datetime:
    dt = datetime.fromisoformat(text)
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def live(cfg: Config) -> None:
    """Every 60 s, simulate the hours completed since the last run."""
    while True:
        try:
            engine.live_once(cfg)
        except engine.LockBusy as exc:
            log.warning("live: %s; skipping this round", exc)
        except psycopg.OperationalError as exc:
            log.error("live: database unavailable: %s", exc)
        time.sleep(LIVE_INTERVAL_SECONDS)


def default(cfg: Config) -> None:
    engine.init_db(cfg)
    with engine.connect(cfg) as conn:
        empty = engine.is_empty(conn)
    if empty:
        engine.history(cfg)
    else:
        log.info("tables already have data; skipping history")
    live(cfg)


def main(argv: list[str] | None = None) -> int:
    logging.Formatter.converter = time.gmtime  # log times in UTC (SPEC §1)
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    parser = argparse.ArgumentParser(prog="python -m simulator")
    commands = parser.add_subparsers(dest="command")
    commands.add_parser("init", help="create mocks schemas and tables (re-runnable)")
    history = commands.add_parser("history", help="simulate SIM_HISTORY_MONTHS up to now")
    history.add_argument("--end", type=_utc, help="ISO time to stop at (default: now)")
    commands.add_parser("live", help="every 60 s, simulate up to the last completed hour")
    correct = commands.add_parser("correct-payment", help="change a past payment's amount")
    correct.add_argument("--payment-id", required=True)
    correct.add_argument("--amount", required=True, type=Decimal)
    commands.add_parser("e2e-scenario", help="create one user, subscription and charge")
    args = parser.parse_args(argv)

    cfg = load_config()
    try:
        if args.command is None:
            default(cfg)
        elif args.command == "init":
            engine.init_db(cfg)
        elif args.command == "history":
            engine.history(cfg, args.end)
        elif args.command == "live":
            live(cfg)
        elif args.command == "correct-payment":
            engine.correct_payment(cfg, args.payment_id, args.amount)
        elif args.command == "e2e-scenario":
            engine.e2e_scenario(cfg)
    except engine.SimulatorError as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Entry point: `python -m mock_services` (env SERVICE, MOCKS_DSN, LOG_LEVEL, FAULT_*)."""

import logging
import os
import random
import time

import uvicorn

from mock_services.app import create_app
from mock_services.faults import FaultConfig


def main() -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    logging.Formatter.converter = time.gmtime  # SPEC §1: log time in UTC
    app = create_app(
        service=os.environ["SERVICE"],
        dsn=os.environ["MOCKS_DSN"],
        faults=FaultConfig.from_env(os.environ),
        rng=random.Random(),
    )
    uvicorn.run(app, host="0.0.0.0", port=8000, workers=1, log_config=None)


if __name__ == "__main__":
    main()

"""FastAPI app: SERVICE decides which endpoints are mounted (SPEC §5.1)."""

import logging
import random
import time
from collections.abc import Callable
from datetime import datetime
from typing import Annotated

import psycopg
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse

from mock_services import pagination
from mock_services.faults import RETRY_AFTER_SECONDS, FaultConfig, apply_item_faults, roll_request
from mock_services.resources import RESOURCES, SERVICES, Resource

logger = logging.getLogger(__name__)


def _parse(name: str, value: str | None) -> datetime | None:
    if value is None:
        return None
    try:
        return pagination.parse_timestamp(value)
    except ValueError as exc:
        raise HTTPException(422, detail=f"invalid {name}: {exc}") from exc


def _add_data_route(
    app: FastAPI,
    resource: Resource,
    dsn: str,
    faults: FaultConfig,
    rng: random.Random,
    sleep: Callable[[float], None],
) -> None:
    # Sync handler: runs in the thread pool, so a fault sleep does not block /health.
    def handler(
        since: str | None = None,
        until: str | None = None,
        cursor: str | None = None,
        limit: Annotated[int, Query(ge=1, le=1000)] = 500,
    ) -> JSONResponse:
        since_ts, until_ts = _parse("since", since), _parse("until", until)
        after = None
        if cursor is not None:
            try:
                after = pagination.decode_cursor(cursor)
            except ValueError as exc:
                raise HTTPException(422, detail="invalid cursor") from exc
        delay, status = roll_request(faults, rng)
        if delay:
            logger.info("fault: sleeping %.1fs on %s", delay, resource.path)
            sleep(delay)
        if status == 429:
            logger.info("fault: 429 on %s", resource.path)
            return JSONResponse(
                {"detail": "rate limited"}, 429, headers={"Retry-After": RETRY_AFTER_SECONDS}
            )
        if status == 500:
            logger.info("fault: 500 on %s", resource.path)
            return JSONResponse({"detail": "injected error"}, 500)
        rows, next_cursor = pagination.fetch_page(dsn, resource, since_ts, until_ts, after, limit)
        rows = apply_item_faults(rows, resource.required, faults, rng)
        return JSONResponse({"data": rows, "next_cursor": next_cursor})

    app.add_api_route(resource.path, handler, methods=["GET"], name=resource.path.strip("/"))


def create_app(
    service: str,
    dsn: str,
    faults: FaultConfig,
    rng: random.Random,
    sleep: Callable[[float], None] = time.sleep,
) -> FastAPI:
    if service not in SERVICES:
        raise ValueError(f"SERVICE must be one of {sorted(SERVICES)}, got {service!r}")
    app = FastAPI(title=f"mock-{service}", docs_url=None, redoc_url=None, openapi_url=None)

    @app.get("/health")
    def health() -> JSONResponse:
        try:
            with pagination.connect(dsn) as conn:
                conn.execute("SELECT 1")
        except psycopg.Error as exc:
            logger.warning("health: database unreachable: %s", exc)
            return JSONResponse({"status": "error"}, 503)
        return JSONResponse({"status": "ok"})

    for resource in RESOURCES:
        if resource.service == service:
            _add_data_route(app, resource, dsn, faults, rng, sleep)
    return app

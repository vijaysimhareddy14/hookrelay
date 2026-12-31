"""HTTP API: `uvicorn hookrelay.main:app`."""

from __future__ import annotations

import logging
import os
import time
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, PlainTextResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import text

from . import __version__
from .api import auth, endpoints, errors, events
from .config import get_settings
from .db import create_all, get_engine
from .observability import HTTP_LATENCY, HTTP_REQUESTS, log, request_id_var, setup_logging
from .queue import get_redis

logger = logging.getLogger("hookrelay.api")


@asynccontextmanager
async def lifespan(_: FastAPI):
    setup_logging()
    if get_settings().env != "production":
        await create_all()  # production runs `alembic upgrade head` in the release step instead
    log(logger, logging.INFO, "api started", version=__version__, env=get_settings().env)
    # Single-process mode for free hosting tiers that have no background workers.
    embedded, tasks = None, []
    if os.environ.get("RUN_EMBEDDED_WORKER", "").lower() in ("1", "true", "yes"):
        from .worker import Worker

        embedded = Worker(concurrency=int(os.environ.get("WORKER_CONCURRENCY", "4")), name="embedded")
        tasks = await embedded.start()
    yield
    if embedded is not None:
        await embedded.stop(tasks, close_shared=False)
    await get_redis().aclose()
    await get_engine().dispose()  # graceful shutdown: return pooled connections


app = FastAPI(
    title="HookRelay",
    version=__version__,
    lifespan=lifespan,
    description="Reliable, signed webhook delivery with retries, dead-lettering and replay.",
)
errors.install(app)
app.include_router(auth.router)
app.include_router(endpoints.router)
app.include_router(events.router)


@app.middleware("http")
async def request_context(request: Request, call_next):
    rid = request.headers.get("X-Request-ID") or uuid.uuid4().hex
    rid = rid[:64]
    token = request_id_var.set(rid)
    start = time.perf_counter()
    status = 500
    try:
        response = await call_next(request)
        status = response.status_code
    finally:
        elapsed = time.perf_counter() - start
        route = request.scope.get("route")
        path = getattr(route, "path", "unmatched")
        HTTP_REQUESTS.labels(request.method, path, str(status)).inc()
        HTTP_LATENCY.labels(request.method, path).observe(elapsed)
        if path not in ("/metrics", "/healthz"):
            log(
                logger,
                logging.INFO,
                "request",
                method=request.method,
                path=path,
                status=status,
                ms=round(elapsed * 1000, 2),
            )
        request_id_var.reset(token)
    response.headers["X-Request-ID"] = rid
    # Security headers (API only serves JSON).
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "no-referrer"
    response.headers["Strict-Transport-Security"] = "max-age=63072000; includeSubDomains"
    rl = getattr(request.state, "rate_limit", None)
    if rl is not None:
        response.headers["X-RateLimit-Limit"] = str(get_settings().rate_limit_burst)
        response.headers["X-RateLimit-Remaining"] = str(rl.remaining)
    return response


@app.get("/healthz", tags=["ops"])
async def healthz() -> dict:
    """Liveness: the process is up."""
    return {"status": "ok", "version": __version__}


@app.get("/readyz", tags=["ops"])
async def readyz():
    """Readiness: dependencies reachable. Load balancers route traffic only when this passes."""
    checks = {}
    try:
        async with get_engine().connect() as conn:
            await conn.execute(text("SELECT 1"))
        checks["database"] = "ok"
    except Exception as exc:  # noqa: BLE001
        checks["database"] = f"error: {type(exc).__name__}"
    try:
        await get_redis().ping()
        checks["redis"] = "ok"
    except Exception as exc:  # noqa: BLE001
        checks["redis"] = f"error: {type(exc).__name__}"
    ok = all(v == "ok" for v in checks.values())
    return JSONResponse({"status": "ok" if ok else "degraded", "checks": checks}, status_code=200 if ok else 503)


@app.get("/metrics", tags=["ops"], include_in_schema=False)
async def metrics() -> PlainTextResponse:
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)

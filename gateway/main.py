"""FastAPI application: wires settings, Postgres, Redis, HTTP client and routes.

Startup order matters: connect to Postgres, apply migrations, then accept traffic.
On shutdown, pending ledger writes are drained before the pool is closed so no
usage events are dropped.

Circuit breakers live in this process's memory. A background task copies their
state to Redis every few seconds (`sluice:breakers:<instance>`, expiring after
10 s) so the dashboard can show every replica's view without calling each one.
"""

import asyncio
import contextlib
import json
import logging
import socket
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse

from core.breaker import BreakerRegistry
from core.cache import ResponseCache
from core.ledger import Ledger
from core.limiter import TokenLimiter
from core.models_config import load_models
from core.redis_client import make_redis
from core.router import RetryPolicy, Router
from gateway import routes_admin, routes_chat
from gateway.db import create_pool, run_migrations
from gateway.settings import Settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("gateway")

INSTANCE_ID = socket.gethostname()
BREAKER_PUBLISH_EVERY_S = 2.0
BREAKER_KEY_TTL_S = 10


async def publish_breakers(app: FastAPI) -> None:
    key = f"sluice:breakers:{INSTANCE_ID}"
    while True:
        snapshot = {"instance": INSTANCE_ID, "at": time.time(), **app.state.breakers.snapshot()}
        try:
            await app.state.redis.set(key, json.dumps(snapshot), ex=BREAKER_KEY_TTL_S)
        except Exception as exc:  # dashboards are best effort
            logger.debug("could not publish breaker state: %s", exc)
        await asyncio.sleep(BREAKER_PUBLISH_EVERY_S)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = Settings.from_env()
    app.state.settings = settings
    app.state.models = load_models(settings.models_config)
    app.state.db = await create_pool(settings.database_url)
    await run_migrations(app.state.db, settings.migrations_dir)
    app.state.redis = make_redis(settings.redis_url)
    app.state.http = httpx.AsyncClient(
        timeout=httpx.Timeout(settings.total_timeout_s, connect=settings.connect_timeout_s)
    )
    app.state.ledger = Ledger(app.state.db)
    app.state.breakers = BreakerRegistry()
    for model in app.state.models.values():
        app.state.breakers.get(model.provider)
    app.state.router = Router(
        app.state.models,
        app.state.http,
        app.state.breakers,
        RetryPolicy(max_retries=settings.max_retries, attempt_timeout_s=settings.total_timeout_s),
    )
    app.state.limiter = TokenLimiter(app.state.redis, settings.limiter_fail_mode)
    app.state.cache = ResponseCache(app.state.redis, settings.cache_ttl_s)
    publisher = asyncio.create_task(publish_breakers(app))
    logger.info("gateway %s ready with models: %s", INSTANCE_ID, ", ".join(app.state.models))
    try:
        yield
    finally:
        publisher.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await publisher
        await app.state.ledger.drain()
        await app.state.http.aclose()
        await app.state.redis.aclose()
        await app.state.db.close()


app = FastAPI(title="Sluice gateway", lifespan=lifespan)
app.include_router(routes_admin.router)
app.include_router(routes_chat.router)


@app.middleware("http")
async def request_id_middleware(
    request: Request, call_next: Callable[[Request], Awaitable[Response]]
) -> Response:
    """Give every request an id, expose it as X-Request-Id, and use it in the ledger."""
    request_id = uuid.uuid4().hex
    request.state.request_id = request_id
    response = await call_next(request)
    response.headers["X-Request-Id"] = request_id
    response.headers["X-Gateway-Instance"] = INSTANCE_ID
    return response


@app.get("/healthz")
async def healthz(request: Request) -> JSONResponse:
    checks: dict[str, str] = {}
    try:
        await request.app.state.db.fetchval("SELECT 1")
        checks["postgres"] = "ok"
    except Exception as exc:
        checks["postgres"] = f"error: {exc}"
    try:
        await request.app.state.redis.ping()
        checks["redis"] = "ok"
    except Exception as exc:
        checks["redis"] = f"error: {exc}"
    healthy = all(v == "ok" for v in checks.values())
    body = {"status": "ok" if healthy else "degraded", **checks}
    return JSONResponse(body, 200 if healthy else 503)

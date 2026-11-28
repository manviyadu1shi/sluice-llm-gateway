"""FastAPI application: wires settings, Postgres, Redis, HTTP client and routes.

Startup order matters: connect to Postgres, apply migrations, then accept traffic.
On shutdown, pending ledger writes are drained before the pool is closed so no
usage events are dropped.

Circuit breakers live in this process's memory. A background task copies their
state to Redis every few seconds (see `core.breaker.publish_breakers`) so the
dashboard can show every replica's view without calling each one.
"""

import asyncio
import contextlib
import logging
import socket
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse

from core.breaker import BreakerRegistry, publish_breakers
from core.cache import ResponseCache
from core.db import create_pool, run_migrations
from core.ledger import Ledger
from core.limiter import TokenLimiter
from core.models_config import load_models
from core.provider_stats import ProviderStats
from core.redis_client import make_redis
from core.router import RetryPolicy, Router
from core.scheduler import FairScheduler
from core.semantic_cache import Embedder, SemanticCache
from gateway import routes_admin, routes_batch, routes_chat
from gateway.settings import Settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("gateway")

INSTANCE_ID = socket.gethostname()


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
        on_attempt=ProviderStats(app.state.redis).record,
    )
    app.state.limiter = TokenLimiter(app.state.redis, settings.limiter_fail_mode)
    app.state.cache = ResponseCache(app.state.redis, settings.cache_ttl_s)
    app.state.semantic_cache = None
    if settings.semantic_cache:
        app.state.semantic_cache = SemanticCache(
            app.state.redis, settings.semantic_threshold, ttl_s=settings.cache_ttl_s
        )
        app.state.embedder = Embedder(app.state.http, settings.embeddings_url)
    app.state.scheduler = FairScheduler(app.state.redis)
    publisher = asyncio.create_task(
        publish_breakers(app.state.redis, app.state.breakers, f"gateway-{INSTANCE_ID}")
    )
    logger.info(
        "gateway %s ready with models: %s (semantic cache %s)",
        INSTANCE_ID,
        ", ".join(app.state.models),
        f"on, threshold {settings.semantic_threshold}" if settings.semantic_cache else "off",
    )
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
app.include_router(routes_batch.router)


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

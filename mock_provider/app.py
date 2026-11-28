"""Fake AI provider used for tests, chaos experiments and benchmarks.

It speaks the same `/v1/chat/completions` shape as OpenAI (streaming and
non-streaming) and answers instantly with a deterministic echo, so gateway
behaviour can be measured without a real model. Its failure modes are switched
at runtime through `POST /admin/behavior`:

    latency_ms       extra delay before every answer
    error_rate       probability (0..1) of an HTTP 500
    rate_limit_rate  probability (0..1) of an HTTP 429
    timeout          if true, never answer (the caller's timeout fires)
    down             if true, always answer HTTP 503

POST replaces the whole behavior, so `POST /admin/behavior {}` resets to healthy.

`GET /admin/stats` counts chat requests received by HTTP status, so chaos scripts
can check what the gateway actually sent (for example, that a 429 is not retried).
`POST /admin/stats/reset` zeroes the counters.
"""

import asyncio
import os
import random
import time
import uuid
from collections import Counter
from collections.abc import AsyncIterator
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field

from core.sse import DONE, format_event
from core.tokens import estimate_prompt_tokens

PROVIDER_NAME = os.getenv("PROVIDER_NAME", "mock")
STREAM_CHUNK_DELAY_S = 0.01
TIMEOUT_SLEEP_S = 3600

app = FastAPI(title=f"Mock provider ({PROVIDER_NAME})")
rng = random.Random()


class Behavior(BaseModel):
    latency_ms: int = Field(default=0, ge=0)
    error_rate: float = Field(default=0.0, ge=0.0, le=1.0)
    rate_limit_rate: float = Field(default=0.0, ge=0.0, le=1.0)
    timeout: bool = False
    down: bool = False


app.state.behavior = Behavior()
app.state.stats = Counter()


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok", "provider": PROVIDER_NAME}


@app.get("/admin/behavior")
async def get_behavior() -> Behavior:
    return app.state.behavior


@app.post("/admin/behavior")
async def set_behavior(behavior: Behavior) -> Behavior:
    app.state.behavior = behavior
    return behavior


@app.get("/admin/stats")
async def get_stats() -> dict[str, Any]:
    stats: Counter[str] = app.state.stats
    return {"requests": sum(stats.values()), "by_status": dict(stats)}


@app.post("/admin/stats/reset")
async def reset_stats() -> dict[str, Any]:
    app.state.stats = Counter()
    return {"requests": 0, "by_status": {}}


@app.get("/v1/models")
async def list_models() -> dict[str, Any]:
    return {"object": "list", "data": [{"id": PROVIDER_NAME, "object": "model"}]}


def _error(status: int, message: str, headers: dict[str, str] | None = None) -> JSONResponse:
    app.state.stats[str(status)] += 1
    body = {"error": {"message": message, "type": "mock_error", "code": status}}
    return JSONResponse(body, status_code=status, headers=headers)


def _reply_text(messages: list[dict[str, Any]]) -> str:
    last_user = next((m.get("content") for m in reversed(messages) if m.get("role") == "user"), "")
    return f"[{PROVIDER_NAME}] You said: {str(last_user)[:200]}"


@app.post("/v1/chat/completions")
async def chat_completions(request: Request) -> Any:
    behavior: Behavior = app.state.behavior
    body = await request.json()
    messages = body.get("messages") or []
    model = body.get("model") or PROVIDER_NAME

    if behavior.down:
        return _error(503, f"{PROVIDER_NAME} is down")
    if behavior.timeout:
        await asyncio.sleep(TIMEOUT_SLEEP_S)
    if behavior.latency_ms:
        await asyncio.sleep(behavior.latency_ms / 1000)
    if rng.random() < behavior.rate_limit_rate:
        return _error(429, f"{PROVIDER_NAME} rate limit", headers={"Retry-After": "1"})
    if rng.random() < behavior.error_rate:
        return _error(500, f"{PROVIDER_NAME} internal error")

    text = _reply_text(messages)
    words = text.split(" ")
    usage = {
        "prompt_tokens": estimate_prompt_tokens(messages),
        "completion_tokens": len(words),
        "total_tokens": estimate_prompt_tokens(messages) + len(words),
    }
    completion_id = f"chatcmpl-{uuid.uuid4().hex[:24]}"
    created = int(time.time())

    app.state.stats["200"] += 1
    if not body.get("stream"):
        return {
            "id": completion_id,
            "object": "chat.completion",
            "created": created,
            "model": model,
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": text},
                    "finish_reason": "stop",
                }
            ],
            "usage": usage,
        }

    include_usage = bool((body.get("stream_options") or {}).get("include_usage"))
    base = {
        "id": completion_id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
    }

    async def events() -> AsyncIterator[str]:
        first = {"index": 0, "delta": {"role": "assistant", "content": ""}, "finish_reason": None}
        yield format_event({**base, "choices": [first]})
        for i, word in enumerate(words):
            piece = word if i == 0 else f" {word}"
            choice = {"index": 0, "delta": {"content": piece}, "finish_reason": None}
            yield format_event({**base, "choices": [choice]})
            await asyncio.sleep(STREAM_CHUNK_DELAY_S)
        last = {"index": 0, "delta": {}, "finish_reason": "stop"}
        yield format_event({**base, "choices": [last]})
        if include_usage:
            yield format_event({**base, "choices": [], "usage": usage})
        yield format_event(DONE)

    return StreamingResponse(events(), media_type="text/event-stream")

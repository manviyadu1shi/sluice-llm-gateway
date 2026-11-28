"""OpenAI-compatible chat endpoint: `POST /v1/chat/completions` and `GET /v1/models`.

The order of checks for one request:
  1. auth (dependency) and model lookup
  2. exact-match cache: a HIT is answered from Redis, uses no quota, costs $0;
     then, if SEMANTIC_CACHE=true, the semantic cache (a near-identical question)
  3. quota: reserve estimated tokens in the team's bucket, or answer 429
  4. router: first healthy provider in the fallback chain answers
  5. settle: reconcile the reservation with real usage, write the ledger row

Every response carries X-Request-Id, X-Cache (HIT, SEMANTIC-HIT, MISS or BYPASS)
and X-Provider (the provider that answered, "cache", or "none"). A semantic hit also
carries X-Semantic-Similarity.
"""

import logging
from typing import Any

import httpx
import numpy as np
from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse, Response

from core.cache import is_cacheable, make_cache_key
from core.limiter import LimiterUnavailable, Reservation, retry_after_header
from core.models_config import ModelConfig
from core.router import AllProvidersFailed, ProviderClientError
from core.semantic_cache import SemanticHit, fingerprint, last_user_text
from core.tokens import completion_usage, estimate_prompt_tokens
from gateway.accounting import RequestAccount
from gateway.auth import Caller, require_api_key
from gateway.schemas import ChatRequest, build_upstream_payload
from gateway.streaming import stream_chat

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/v1")


def error_response(status: int, message: str, headers: dict[str, str], kind: str) -> JSONResponse:
    return JSONResponse({"error": {"message": message, "type": kind}}, status, headers=headers)


def quota_response(reservation: Reservation, headers: dict[str, str]) -> JSONResponse:
    if reservation.reason == "too_large":
        msg = (
            f"request needs up to {reservation.reserved} tokens but the team limit is "
            f"{reservation.tokens_per_minute} per minute; lower max_tokens"
        )
        return error_response(429, msg, headers, "request_too_large")
    headers = {**headers, "Retry-After": retry_after_header(reservation.retry_after_s)}
    if reservation.reason == "monthly_budget":
        return error_response(429, "monthly token budget exhausted", headers, "budget_exceeded")
    return error_response(429, "tokens-per-minute limit reached", headers, "rate_limit_exceeded")


@router.get("/models")
async def list_models(request: Request, _: Caller = Depends(require_api_key)) -> dict[str, Any]:
    models: dict[str, ModelConfig] = request.app.state.models
    data = [{"id": m.name, "object": "model", "owned_by": m.provider} for m in models.values()]
    return {"object": "list", "data": data}


@router.post("/chat/completions")
async def chat_completions(
    body: ChatRequest, request: Request, caller: Caller = Depends(require_api_key)
) -> Response:
    state = request.app.state
    headers = {"X-Request-Id": request.state.request_id, "X-Cache": "MISS", "X-Provider": "none"}
    if body.model not in state.models:
        msg = f"unknown model {body.model!r}"
        return error_response(404, msg, headers, "invalid_request_error")
    if body.max_tokens is None:
        # A known ceiling on output makes the quota reservation an upper bound.
        body = body.model_copy(update={"max_tokens": state.settings.default_max_tokens})
    messages = body.message_dicts()
    account = RequestAccount(request, caller, body.model)

    # 2. cache
    cache_key = None
    semantic: SemanticHit | tuple[str, np.ndarray] | None = None
    if is_cacheable(body.temperature, body.stream):
        cache_key = make_cache_key(
            caller.team_id,
            body.model,
            messages,
            body.temperature or 0.0,
            body.max_tokens,
            body.model_extra,
        )
        cached = await state.cache.get(cache_key)
        if cached is not None:
            headers.update({"X-Cache": "HIT", "X-Provider": "cache"})
            prompt, completion = completion_usage(cached, messages)
            await account.settle("ok", None, prompt, completion, cache_hit=True)
            return JSONResponse(cached, headers=headers)
        # 2b. semantic cache (SEMANTIC_CACHE=true only)
        semantic = await semantic_probe(state, caller.team_id, body, messages)
        if isinstance(semantic, SemanticHit):
            headers.update(
                {
                    "X-Cache": "SEMANTIC-HIT",
                    "X-Provider": "cache",
                    "X-Semantic-Similarity": f"{semantic.similarity:.4f}",
                }
            )
            prompt, completion = completion_usage(semantic.response, messages)
            await account.settle(
                "ok", None, prompt, completion, cache_hit=True, cache_kind="semantic-cache"
            )
            return JSONResponse(semantic.response, headers=headers)
    else:
        headers["X-Cache"] = "BYPASS"

    # 3. quota
    estimate = estimate_prompt_tokens(messages) + (body.max_tokens or 0)
    try:
        reservation = await state.limiter.reserve(
            caller.team_id, caller.tokens_per_minute, caller.monthly_token_budget, estimate
        )
    except LimiterUnavailable:
        await account.settle("error")
        return error_response(503, "quota service unavailable", headers, "service_unavailable")
    if not reservation.allowed:
        await account.settle("rate_limited")
        return quota_response(reservation, headers)
    account.reservation = reservation

    # 4. route
    payload = build_upstream_payload(body)
    if body.stream:
        return await stream_chat(state.router, body.model, payload, messages, headers, account)
    try:
        result = await state.router.complete(body.model, payload)
    except ProviderClientError as exc:
        headers["X-Provider"] = exc.model.provider
        await account.settle("error", exc.model)
        return JSONResponse(exc.body, exc.status_code, headers=headers)
    except AllProvidersFailed as exc:
        logger.warning("request %s: %s", account.request_id, exc)
        await account.settle("error")
        return error_response(502, str(exc), headers, "upstream_error")

    # 5. settle
    headers["X-Provider"] = result.model.provider
    prompt, completion = completion_usage(result.data, messages)
    await account.settle("ok", result.model, prompt, completion)
    if cache_key is not None:
        await state.cache.set(cache_key, result.data)
        if semantic is not None:  # (fingerprint, vector) computed during the lookup
            fp, vector = semantic
            await state.semantic_cache.store(caller.team_id, fp, vector, result.data)
    return JSONResponse(result.data, headers=headers)


async def semantic_probe(
    state: Any, team_id: str, body: ChatRequest, messages: list[dict[str, Any]]
) -> SemanticHit | tuple[str, np.ndarray] | None:
    """Look the request up in the semantic cache.

    Returns a SemanticHit, or (fingerprint, vector) so the answer can be stored
    after a miss, or None when the semantic cache is off or not applicable.
    """
    if state.semantic_cache is None:
        return None
    text = last_user_text(messages)
    if text is None:
        return None
    fp = fingerprint(body.model, messages, body.max_tokens, body.model_extra)
    try:
        vector = (await state.embedder.embed([text]))[0]
    except (httpx.HTTPError, KeyError, ValueError) as exc:
        logger.warning("embedding failed (%s); semantic cache skipped", exc)
        return None
    hit = await state.semantic_cache.lookup(team_id, fp, vector)
    return hit if hit is not None else (fp, vector)

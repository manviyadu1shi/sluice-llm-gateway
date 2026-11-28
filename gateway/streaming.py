"""Streamed chat completions (`stream: true`).

The router returns only once a provider has produced its first token, so any
failover has already happened before the client sees a byte. From then on the
gateway relays that provider's SSE events as they arrive. If the provider dies
mid-stream, the HTTP status (200) is already sent, so the client gets an in-band
error event and the ledger row says "error" with the tokens actually used.
"""

import asyncio
import logging
from collections.abc import AsyncIterator
from typing import Any

import httpx
from fastapi.responses import JSONResponse, Response, StreamingResponse

from core.router import AllProvidersFailed, ProviderClientError, Router
from core.sse import content_from_chunk, format_event, parse_data_line, usage_from_chunk
from core.tokens import estimate_prompt_tokens, estimate_text_tokens
from gateway.accounting import RequestAccount

logger = logging.getLogger(__name__)


class _Tally:
    """Watches events go past to work out token usage at the end."""

    def __init__(self, messages: list[dict[str, Any]]) -> None:
        self.messages = messages
        self.usage: dict[str, Any] | None = None
        self.text: list[str] = []

    def observe(self, line: str) -> None:
        chunk = parse_data_line(line)
        if chunk is not None:
            self.usage = usage_from_chunk(chunk) or self.usage
            self.text.append(content_from_chunk(chunk))

    def tokens(self) -> tuple[int, int]:
        usage = self.usage or {}
        prompt = usage.get("prompt_tokens")
        completion = usage.get("completion_tokens")
        if prompt is None:
            prompt = estimate_prompt_tokens(self.messages)
        if completion is None:
            completion = estimate_text_tokens("".join(self.text))
        return int(prompt), int(completion)


async def stream_chat(
    router: Router,
    model_name: str,
    payload: dict[str, Any],
    messages: list[dict[str, Any]],
    headers: dict[str, str],
    account: RequestAccount,
) -> Response:
    try:
        opened = await router.open_stream(model_name, payload)
    except ProviderClientError as exc:
        headers["X-Provider"] = exc.model.provider
        await account.settle("error", exc.model)
        return JSONResponse(exc.body, exc.status_code, headers=headers)
    except AllProvidersFailed as exc:
        logger.warning("request %s: %s", account.request_id, exc)
        await account.settle("error")
        body = {"error": {"message": str(exc), "type": "upstream_error"}}
        return JSONResponse(body, 502, headers=headers)

    headers["X-Provider"] = opened.model.provider
    tally = _Tally(messages)

    async def relay() -> AsyncIterator[str]:
        status = "error"
        try:
            for line in opened.first_lines:
                tally.observe(line)
                yield f"{line}\n\n"
            async for line in opened.rest:
                if not line.startswith("data:"):
                    continue  # blank separators and comments; each event is re-framed
                tally.observe(line)
                yield f"{line}\n\n"
            status = "ok"
        except httpx.HTTPError as exc:
            logger.warning("provider %s failed mid-stream: %r", opened.model.provider, exc)
            yield format_event({"error": {"message": "upstream stream interrupted"}})
        finally:
            await opened.aclose()
            prompt, completion = tally.tokens()
            # shield: finish the bookkeeping even if the client disconnected.
            await asyncio.shield(account.settle(status, opened.model, prompt, completion))

    return StreamingResponse(relay(), media_type="text/event-stream", headers=headers)

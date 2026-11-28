"""Close the books on one request: reconcile its quota and write its ledger row.

Every chat request ends in exactly one `settle()` call, whatever happened:
served, served from cache, rejected by quota, or failed. Keeping that in one
place means no path can forget to refund a reservation or skip the ledger.
"""

import time
from decimal import Decimal
from typing import Any

from fastapi import Request

from core.ledger import UsageEvent
from core.limiter import Reservation
from core.models_config import ModelConfig
from core.pricing import cost_usd
from core.tokens import estimate_prompt_tokens, estimate_text_tokens
from gateway.auth import Caller


def usage_tokens(data: dict[str, Any], messages: list[dict[str, Any]]) -> tuple[int, int]:
    """(prompt, completion) from a completion body, estimated if usage is missing."""
    usage = data.get("usage") or {}
    prompt = usage.get("prompt_tokens")
    if prompt is None:
        prompt = estimate_prompt_tokens(messages)
    completion = usage.get("completion_tokens")
    if completion is None:
        choices = data.get("choices") or [{}]
        text = str((choices[0].get("message") or {}).get("content") or "")
        completion = estimate_text_tokens(text)
    return int(prompt), int(completion)


class RequestAccount:
    def __init__(self, request: Request, caller: Caller, requested_model: str) -> None:
        self.state = request.app.state
        self.request_id: str = request.state.request_id
        self.caller = caller
        self.requested_model = requested_model
        self.started = time.monotonic()
        self.reservation: Reservation | None = None
        self._settled = False

    async def settle(
        self,
        status: str,
        served: ModelConfig | None = None,
        prompt_tokens: int = 0,
        completion_tokens: int = 0,
        cache_hit: bool = False,
    ) -> None:
        """status is one of: ok, error, rate_limited."""
        if self._settled:
            return
        self._settled = True
        if self.reservation is not None:
            await self.state.limiter.reconcile(self.reservation, prompt_tokens + completion_tokens)

        if cache_hit:
            provider, cost = "cache", Decimal(0)
        elif served is not None:
            provider, cost = served.provider, cost_usd(served, prompt_tokens, completion_tokens)
        else:
            provider, cost = None, Decimal(0)

        self.state.ledger.record(
            UsageEvent(
                team_id=self.caller.team_id,
                key_id=self.caller.key_id,
                request_id=self.request_id,
                model=self.requested_model,
                provider=provider,
                status=status,
                cache_hit=cache_hit,
                prompt_tokens=prompt_tokens,
                completion_tokens=completion_tokens,
                cost_usd=cost,
                latency_ms=int((time.monotonic() - self.started) * 1000),
            )
        )

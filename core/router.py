"""Send a chat request to the first healthy provider in the model's fallback chain.

For model X the chain is [X] + X.fallback from config/models.yaml. For each
provider in the chain:

  * skip it instantly if its circuit breaker is open;
  * call it, with a per-attempt timeout (connect 2 s, total 30 s);
  * on a timeout or HTTP 5xx, retry the same provider up to `max_retries` times
    with exponential backoff and full jitter;
  * on HTTP 429, a connection error or a malformed reply, move on to the next
    provider without retrying (429 means "not now", so hammering it is pointless);
  * on any other 4xx, stop and hand the error to the client: the request itself is
    bad, and every provider would reject it.

Streaming uses the same loop, but a stream only counts as successful once its
first token arrives. Until then the gateway has sent the client nothing, so
failing over is invisible. After that the stream belongs to that provider.

Used by the gateway and (later) the batch workers, so it has no FastAPI imports.
"""

import asyncio
import logging
import random
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

import httpx

from core.breaker import BreakerRegistry
from core.models_config import ModelConfig
from core.sse import DONE, content_from_chunk, parse_data_line

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class RetryPolicy:
    max_retries: int = 2
    backoff_base_s: float = 0.1
    backoff_cap_s: float = 2.0
    attempt_timeout_s: float = 30.0


@dataclass(frozen=True)
class Attempt:
    provider: str
    outcome: str  # "ok", "http_503", "timeout", "connect_error", "breaker_open", ...


class ProviderClientError(Exception):
    """The provider rejected the request itself (4xx other than 429)."""

    def __init__(self, model: ModelConfig, status_code: int, body: Any) -> None:
        super().__init__(f"{model.provider} returned HTTP {status_code}")
        self.model = model
        self.status_code = status_code
        self.body = body


class AllProvidersFailed(Exception):
    def __init__(self, attempts: list[Attempt]) -> None:
        summary = ", ".join(f"{a.provider}:{a.outcome}" for a in attempts) or "no providers"
        super().__init__(f"all providers failed ({summary})")
        self.attempts = attempts


class _Retryable(Exception):
    """Timeout or 5xx: worth trying the same provider again."""


class _Failover(Exception):
    """429, connection error, bad reply: give up on this provider, try the next."""


@dataclass
class Completion:
    model: ModelConfig
    data: dict[str, Any]
    attempts: list[Attempt] = field(default_factory=list)


@dataclass
class OpenStream:
    """A provider stream whose first token has arrived. `first_lines` were read
    while waiting for it; `rest` yields the remaining raw lines."""

    model: ModelConfig
    response: httpx.Response
    first_lines: list[str]
    rest: AsyncIterator[str]
    attempts: list[Attempt] = field(default_factory=list)

    async def aclose(self) -> None:
        await self.response.aclose()


def _check_status(model: ModelConfig, resp: httpx.Response) -> None:
    code = resp.status_code
    if code < 400:
        return
    if code >= 500:
        raise _Retryable(f"http_{code}")
    if code == 429:
        raise _Failover("http_429")
    try:
        body = resp.json()
    except ValueError:
        body = {"error": {"message": resp.text[:500], "type": "provider_error"}}
    raise ProviderClientError(model, code, body)


class Router:
    def __init__(
        self,
        models: dict[str, ModelConfig],
        http: httpx.AsyncClient,
        breakers: BreakerRegistry,
        policy: RetryPolicy = RetryPolicy(),
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        rand: Callable[[], float] = random.random,
        on_attempt: Callable[[str, str, float], None] | None = None,
    ) -> None:
        self.models = models
        self.http = http
        self.breakers = breakers
        self.policy = policy
        self._sleep = sleep
        self._rand = rand
        self._on_attempt = on_attempt  # (provider, outcome, latency_ms) for statistics

    def _note(self, attempts: list[Attempt], provider: str, outcome: str, started: float) -> None:
        attempts.append(Attempt(provider, outcome))
        if self._on_attempt is not None:
            self._on_attempt(provider, outcome, (time.monotonic() - started) * 1000)

    def chain(self, model_name: str) -> list[ModelConfig]:
        first = self.models[model_name]
        names = [first.name] + [n for n in first.fallback if n != first.name]
        return [self.models[n] for n in dict.fromkeys(names)]

    def backoff_s(self, retry_number: int) -> float:
        """Full jitter: a random wait between 0 and base * 2^n (capped)."""
        ceiling = min(self.policy.backoff_cap_s, self.policy.backoff_base_s * 2**retry_number)
        return self._rand() * ceiling

    async def complete(self, model_name: str, payload: dict[str, Any]) -> Completion:
        return await self._route(model_name, payload, self._complete_once)

    async def open_stream(self, model_name: str, payload: dict[str, Any]) -> OpenStream:
        return await self._route(model_name, payload, self._open_stream_once)

    async def _route(self, model_name: str, payload: dict[str, Any], call_once: Any) -> Any:
        attempts: list[Attempt] = []
        for model in self.chain(model_name):
            breaker = self.breakers.get(model.provider)
            upstream = {**payload, "model": model.upstream_model}
            for try_number in range(self.policy.max_retries + 1):
                started = time.monotonic()
                if not breaker.allow():
                    self._note(attempts, model.provider, "breaker_open", started)
                    break
                try:
                    async with asyncio.timeout(self.policy.attempt_timeout_s):
                        result = await call_once(model, upstream)
                except ProviderClientError as exc:
                    breaker.record_success()  # the provider is alive; the request is bad
                    self._note(attempts, model.provider, f"http_{exc.status_code}", started)
                    raise
                except (_Retryable, httpx.TimeoutException, TimeoutError) as exc:
                    outcome = str(exc) if isinstance(exc, _Retryable) else "timeout"
                    breaker.record_failure()
                    self._note(attempts, model.provider, outcome, started)
                    if try_number < self.policy.max_retries:
                        await self._sleep(self.backoff_s(try_number))
                        continue
                    break
                except (_Failover, httpx.TransportError) as exc:
                    outcome = str(exc) if isinstance(exc, _Failover) else "connect_error"
                    breaker.record_failure()
                    self._note(attempts, model.provider, outcome, started)
                    break
                breaker.record_success()
                self._note(attempts, model.provider, "ok", started)
                result.attempts = attempts
                if len(attempts) > 1:
                    logger.info("served by %s after %s", model.provider, attempts[:-1])
                return result
        raise AllProvidersFailed(attempts)

    async def _complete_once(self, model: ModelConfig, payload: dict[str, Any]) -> Completion:
        resp = await self.http.post(model.chat_url, json=payload)
        _check_status(model, resp)
        try:
            data = resp.json()
        except ValueError:
            raise _Failover("invalid_json") from None
        if not isinstance(data, dict) or "choices" not in data:
            raise _Failover("invalid_reply")
        return Completion(model, data)

    async def _open_stream_once(self, model: ModelConfig, payload: dict[str, Any]) -> OpenStream:
        request = self.http.build_request("POST", model.chat_url, json=payload)
        resp = await self.http.send(request, stream=True)
        try:
            if resp.status_code >= 400:
                await resp.aread()
                _check_status(model, resp)
            lines = resp.aiter_lines()
            first_lines: list[str] = []
            async for line in lines:
                if not line.startswith("data:"):
                    continue
                chunk = parse_data_line(line)
                if chunk is not None and "error" in chunk:
                    raise _Failover("stream_error_event")
                first_lines.append(line)
                if line.removeprefix("data:").strip() == DONE or (
                    chunk is not None and _is_first_token(chunk)
                ):
                    return OpenStream(model, resp, first_lines, lines)
            raise _Failover("empty_stream")
        except BaseException:
            await resp.aclose()
            raise


def _is_first_token(chunk: dict[str, Any]) -> bool:
    """True once the chunk carries text, a finish reason, or final usage."""
    if content_from_chunk(chunk) or chunk.get("usage"):
        return True
    return any(c.get("finish_reason") for c in chunk.get("choices") or [])

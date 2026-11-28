"""Router: retries, failover, breaker integration and streaming failover rules.

Providers are faked with httpx.MockTransport, so no network or Docker is needed.
"""

import asyncio
import json
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest

from core.breaker import BreakerRegistry
from core.models_config import ModelConfig
from core.router import AllProvidersFailed, ProviderClientError, RetryPolicy, Router


def model(name: str, fallback: list[str]) -> ModelConfig:
    return ModelConfig(
        name=name,
        provider=name,
        base_url=f"http://{name}/v1",
        upstream_model=f"{name}-upstream",
        input_price_per_1k=0,
        output_price_per_1k=0,
        fallback=fallback,
    )


MODELS = {"a": model("a", ["b", "c"]), "b": model("b", ["c"]), "c": model("c", [])}
OK_BODY = {"choices": [{"message": {"role": "assistant", "content": "hi"}}], "usage": {}}
PAYLOAD = {"model": "a", "messages": [{"role": "user", "content": "x"}]}


def sse(*events: dict[str, Any] | str) -> bytes:
    lines = [f"data: {e if isinstance(e, str) else json.dumps(e)}\n\n" for e in events]
    return "".join(lines).encode()


TOKEN = {"choices": [{"delta": {"content": "hello"}, "finish_reason": None}]}
ROLE = {"choices": [{"delta": {"role": "assistant", "content": ""}, "finish_reason": None}]}


class Script:
    """Per-provider queue of responses (or exceptions); the last one repeats."""

    def __init__(self, **plans: list[Any]) -> None:
        self.plans = plans
        self.calls: list[str] = []
        self.models_sent: list[str] = []

    async def handler(self, request: httpx.Request) -> httpx.Response:
        host = request.url.host
        self.calls.append(host)
        self.models_sent.append(json.loads(request.content)["model"])
        plan = self.plans[host]
        step = plan.pop(0) if len(plan) > 1 else plan[0]
        if isinstance(step, Exception):
            raise step
        if callable(step):
            return await step(request)
        return step


def make_router(script: Script, breakers: BreakerRegistry | None = None, **policy: Any) -> Router:
    client = httpx.AsyncClient(transport=httpx.MockTransport(script.handler))

    async def no_sleep(_: float) -> None:
        return None

    return Router(
        MODELS,
        client,
        breakers or BreakerRegistry(),
        RetryPolicy(**policy),
        sleep=no_sleep,
    )


def ok() -> httpx.Response:
    return httpx.Response(200, json=OK_BODY)


async def test_chain_is_requested_model_then_its_fallbacks() -> None:
    router = make_router(Script())
    assert [m.name for m in router.chain("a")] == ["a", "b", "c"]
    assert [m.name for m in router.chain("c")] == ["c"]


async def test_happy_path_uses_upstream_model_name() -> None:
    script = Script(a=[ok()])
    result = await make_router(script).complete("a", PAYLOAD)
    assert result.model.name == "a"
    assert script.models_sent == ["a-upstream"]


async def test_5xx_is_retried_twice_then_fails_over() -> None:
    script = Script(a=[httpx.Response(503)], b=[ok()])
    result = await make_router(script).complete("a", PAYLOAD)
    assert result.model.name == "b"
    assert script.calls == ["a", "a", "a", "b"]
    assert [x.outcome for x in result.attempts] == ["http_503"] * 3 + ["ok"]


async def test_retry_succeeds_on_same_provider() -> None:
    script = Script(a=[httpx.Response(500), ok()])
    result = await make_router(script).complete("a", PAYLOAD)
    assert result.model.name == "a"
    assert script.calls == ["a", "a"]


async def test_429_fails_over_without_retry() -> None:
    script = Script(a=[httpx.Response(429)], b=[ok()])
    result = await make_router(script).complete("a", PAYLOAD)
    assert result.model.name == "b"
    assert script.calls == ["a", "b"]


async def test_connection_error_fails_over_without_retry() -> None:
    script = Script(a=[httpx.ConnectError("refused")], b=[ok()])
    result = await make_router(script).complete("a", PAYLOAD)
    assert script.calls == ["a", "b"]
    assert result.attempts[0].outcome == "connect_error"


async def test_timeouts_are_retried() -> None:
    script = Script(a=[httpx.ReadTimeout("slow"), ok()])
    result = await make_router(script).complete("a", PAYLOAD)
    assert result.model.name == "a"
    assert result.attempts[0].outcome == "timeout"


async def test_attempt_timeout_cuts_off_a_hanging_provider() -> None:
    async def hang(_: httpx.Request) -> httpx.Response:
        await asyncio.sleep(5)
        return ok()

    script = Script(a=[hang], b=[ok()])
    result = await make_router(script, attempt_timeout_s=0.05, max_retries=0).complete("a", PAYLOAD)
    assert result.model.name == "b"


async def test_other_4xx_goes_back_to_client_without_failover() -> None:
    script = Script(a=[httpx.Response(400, json={"error": {"message": "bad"}})], b=[ok()])
    with pytest.raises(ProviderClientError) as info:
        await make_router(script).complete("a", PAYLOAD)
    assert info.value.status_code == 400
    assert script.calls == ["a"]


async def test_all_failing_raises_with_attempts() -> None:
    script = Script(a=[httpx.Response(500)], b=[httpx.Response(429)], c=[httpx.Response(502)])
    with pytest.raises(AllProvidersFailed) as info:
        await make_router(script, max_retries=0).complete("a", PAYLOAD)
    assert [a.provider for a in info.value.attempts] == ["a", "b", "c"]


async def test_open_breaker_skips_provider_without_calling_it() -> None:
    breakers = BreakerRegistry()
    script = Script(a=[httpx.Response(503)], b=[ok()])
    router = make_router(script, breakers)
    await router.complete("a", PAYLOAD)  # 3 failures on a
    await router.complete("a", PAYLOAD)  # 2 more: a's breaker opens
    assert breakers.get("a").state == "open"
    script.calls.clear()
    result = await router.complete("a", PAYLOAD)
    assert script.calls == ["b"]
    assert result.attempts[0].outcome == "breaker_open"


async def test_backoff_uses_full_jitter_and_cap() -> None:
    router = make_router(Script(), backoff_base_s=0.1, backoff_cap_s=0.3)
    router._rand = lambda: 1.0
    assert [router.backoff_s(n) for n in range(4)] == [0.1, 0.2, 0.3, 0.3]
    router._rand = lambda: 0.0
    assert router.backoff_s(3) == 0.0


async def test_stream_fails_over_before_first_token() -> None:
    script = Script(
        a=[httpx.Response(200, content=sse(ROLE, {"error": {"message": "boom"}}))],
        b=[httpx.Response(200, content=sse(ROLE, TOKEN, "[DONE]"))],
    )
    stream = await make_router(script, max_retries=0).open_stream("a", PAYLOAD)
    assert stream.model.name == "b"
    rest = [line async for line in stream.rest if line]
    await stream.aclose()
    assert stream.first_lines[-1].startswith("data: ") and "hello" in stream.first_lines[-1]
    assert rest == ["data: [DONE]"]


async def test_stream_that_ends_with_no_tokens_fails_over() -> None:
    script = Script(
        a=[httpx.Response(200, content=b"")],
        b=[httpx.Response(200, content=sse(TOKEN, "[DONE]"))],
    )
    stream = await make_router(script, max_retries=0).open_stream("a", PAYLOAD)
    assert stream.model.name == "b"
    await stream.aclose()


class BreaksAfterFirstToken(httpx.AsyncByteStream):
    async def __aiter__(self) -> AsyncIterator[bytes]:
        yield sse(ROLE, TOKEN)
        raise httpx.ReadError("connection lost")


async def test_stream_does_not_fail_over_after_first_token() -> None:
    script = Script(
        a=[httpx.Response(200, stream=BreaksAfterFirstToken())],
        b=[httpx.Response(200, content=sse(TOKEN, "[DONE]"))],
    )
    stream = await make_router(script).open_stream("a", PAYLOAD)
    assert stream.model.name == "a"  # committed to a once a token arrived
    with pytest.raises(httpx.ReadError):
        async for _ in stream.rest:
            pass
    await stream.aclose()
    assert script.calls == ["a"]


async def test_every_attempt_is_reported_for_statistics() -> None:
    seen: list[tuple[str, str]] = []
    script = Script(a=[httpx.Response(429)], b=[httpx.Response(500), ok()])
    router = make_router(script)
    router._on_attempt = lambda provider, outcome, ms: seen.append((provider, outcome))
    await router.complete("a", PAYLOAD)
    assert seen == [("a", "http_429"), ("b", "http_500"), ("b", "ok")]

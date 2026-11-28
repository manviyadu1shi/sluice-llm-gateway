"""Fixtures for tests that run against the Docker Compose stack (`make up`)."""

import asyncio
import os
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass

import asyncpg
import httpx
import pytest

GATEWAY_URL = os.getenv("GATEWAY_URL", "http://localhost:8000")
# The two gateway replicas, one per published host port.
GATEWAY_URLS = os.getenv("GATEWAY_URLS", "http://localhost:8000,http://localhost:8001").split(",")
MOCK_A_URL = os.getenv("MOCK_A_URL", "http://localhost:8101")
MOCK_B_URL = os.getenv("MOCK_B_URL", "http://localhost:8102")
DATABASE_URL = os.getenv("TEST_DATABASE_URL", "postgresql://sluice:sluice@localhost:5433/sluice")
ADMIN_KEY = os.getenv("ADMIN_API_KEY", "dev-admin-key")


@dataclass(frozen=True)
class TeamKey:
    team_id: str
    key_id: str
    key: str


@pytest.fixture
async def gateway() -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(base_url=GATEWAY_URL, timeout=90) as client:
        try:
            resp = await client.get("/healthz")
        except httpx.HTTPError:
            pytest.fail(f"gateway not reachable at {GATEWAY_URL}; run `make up` first")
        assert resp.status_code == 200, resp.text
        yield client


async def reset_providers() -> None:
    """Heal both mocks and close every breaker on every gateway replica."""
    async with httpx.AsyncClient(timeout=10) as client:
        for url in (MOCK_A_URL, MOCK_B_URL):
            await client.post(f"{url}/admin/behavior", json={})
        for url in GATEWAY_URLS:
            resp = await client.post(
                f"{url}/admin/providers/reset", headers={"X-Admin-Key": ADMIN_KEY}
            )
            assert resp.status_code == 200, resp.text


@pytest.fixture
async def mock_a() -> AsyncIterator[httpx.AsyncClient]:
    """Control mock-a; providers are healthy before and after the test."""
    await reset_providers()
    async with httpx.AsyncClient(base_url=MOCK_A_URL, timeout=10) as client:
        yield client
    await reset_providers()


@pytest.fixture
async def db() -> AsyncIterator[asyncpg.Connection]:
    conn = await asyncpg.connect(DATABASE_URL)
    yield conn
    await conn.close()


async def create_team_key(
    gateway: httpx.AsyncClient, tokens_per_minute: int = 10_000, monthly: int = 1_000_000
) -> TeamKey:
    admin = {"X-Admin-Key": ADMIN_KEY}
    team = await gateway.post(
        "/admin/teams",
        headers=admin,
        json={
            "name": f"it-{uuid.uuid4().hex[:8]}",
            "tokens_per_minute": tokens_per_minute,
            "monthly_token_budget": monthly,
        },
    )
    assert team.status_code == 201, team.text
    key = await gateway.post("/admin/keys", headers=admin, json={"team_id": team.json()["id"]})
    assert key.status_code == 201, key.text
    body = key.json()
    return TeamKey(team_id=body["team_id"], key_id=body["id"], key=body["key"])


@pytest.fixture
async def team_key(gateway: httpx.AsyncClient) -> TeamKey:
    return await create_team_key(gateway)


async def wait_for_event(
    db: asyncpg.Connection, request_id: str, timeout_s: float = 10
) -> asyncpg.Record:
    """Ledger writes are asynchronous, so poll briefly for the row."""
    deadline = asyncio.get_running_loop().time() + timeout_s
    while True:
        row = await db.fetchrow("SELECT * FROM usage_events WHERE request_id = $1", request_id)
        if row is not None:
            return row
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError(f"no usage_events row for request {request_id}")
        await asyncio.sleep(0.1)


# --- batch helpers -----------------------------------------------------------


def jsonl(n: int, prefix: str = "q", **extra: object) -> str:
    """A batch file with n short prompts."""
    import json

    lines = []
    for i in range(n):
        line = {
            "custom_id": f"{prefix}{i}",
            "messages": [{"role": "user", "content": f"{prefix} question {i}"}],
            "max_tokens": 20,
            **extra,
        }
        lines.append(json.dumps(line))
    return "\n".join(lines)


async def submit_batch(
    gateway: httpx.AsyncClient, team: TeamKey, body: str, model: str | None = None
) -> dict:
    params = {"model": model} if model else None
    resp = await gateway.post(
        "/v1/batches",
        content=body,
        params=params,
        headers={"Authorization": f"Bearer {team.key}"},
    )
    assert resp.status_code == 201, resp.text
    return resp.json()


async def batch_status(gateway: httpx.AsyncClient, team: TeamKey, job_id: str) -> dict:
    resp = await gateway.get(
        f"/v1/batches/{job_id}", headers={"Authorization": f"Bearer {team.key}"}
    )
    assert resp.status_code == 200, resp.text
    return resp.json()


async def wait_for_batch(
    gateway: httpx.AsyncClient, team: TeamKey, job_id: str, timeout_s: float = 120
) -> dict:
    deadline = asyncio.get_running_loop().time() + timeout_s
    while True:
        try:
            status = await batch_status(gateway, team, job_id)
            if status["status"] == "completed":
                return status
        except httpx.HTTPError:
            pass  # the gateway may be restarting
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError(f"batch {job_id} not completed after {timeout_s}s")
        await asyncio.sleep(0.25)


async def batch_results(gateway: httpx.AsyncClient, team: TeamKey, job_id: str) -> list[dict]:
    import json

    resp = await gateway.get(
        f"/v1/batches/{job_id}/results", headers={"Authorization": f"Bearer {team.key}"}
    )
    assert resp.status_code == 200, resp.text
    return [json.loads(line) for line in resp.text.splitlines() if line]

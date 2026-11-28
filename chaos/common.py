"""Shared helpers for the chaos scripts: clients, Docker control and pass/fail reporting.

Each script lists its EXPECTED outcomes first, then breaks something, measures
what happened, and records every observation as a check. A script passes only
if every check passes; `make chaos` exits non-zero otherwise.
"""

import asyncio
import json
import os
import uuid
from pathlib import Path

import asyncpg
import httpx

ROOT = Path(__file__).resolve().parent.parent
GATEWAYS = ["http://localhost:8000", "http://localhost:8001"]
MOCK_A, MOCK_B = "http://localhost:8101", "http://localhost:8102"
DATABASE_URL = os.getenv("TEST_DATABASE_URL", "postgresql://sluice:sluice@localhost:5433/sluice")
ADMIN = {"X-Admin-Key": os.getenv("ADMIN_API_KEY", "dev-admin-key")}


class Checker:
    def __init__(self, title: str, expected: list[str]) -> None:
        self.title = title
        self.failures = 0
        print(f"\n=== {title} ===\nEXPECTED:")
        for line in expected:
            print(f"  - {line}")
        print("OBSERVED:")

    def check(self, ok: bool, observation: str) -> None:
        print(f"  {'PASS' if ok else 'FAIL'}  {observation}")
        self.failures += 0 if ok else 1

    def finish(self) -> bool:
        verdict = "PASS" if self.failures == 0 else f"FAIL ({self.failures} check(s) failed)"
        print(f"RESULT: {verdict}")
        return self.failures == 0


async def docker(*args: str, check: bool = True) -> str:
    proc = await asyncio.create_subprocess_exec(
        "docker", *args, cwd=ROOT, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT
    )
    out, _ = await proc.communicate()
    if check and proc.returncode != 0:
        raise RuntimeError(f"docker {' '.join(args)} failed: {out.decode()[-400:]}")
    return out.decode()


async def new_key(client: httpx.AsyncClient, tokens_per_minute: int = 1_000_000) -> dict:
    team = await client.post(
        f"{GATEWAYS[0]}/admin/teams",
        headers=ADMIN,
        json={
            "name": f"chaos-{uuid.uuid4().hex[:8]}",
            "tokens_per_minute": tokens_per_minute,
            "monthly_token_budget": 100_000_000,
        },
    )
    team.raise_for_status()
    key = await client.post(
        f"{GATEWAYS[0]}/admin/keys", headers=ADMIN, json={"team_id": team.json()["id"]}
    )
    return {"Authorization": f"Bearer {key.json()['key']}"}


async def reset_providers(client: httpx.AsyncClient) -> None:
    for url in (MOCK_A, MOCK_B):
        await client.post(f"{url}/admin/behavior", json={})
        await client.post(f"{url}/admin/stats/reset")
    for url in GATEWAYS:
        await client.post(f"{url}/admin/providers/reset", headers=ADMIN)


async def chat(
    client: httpx.AsyncClient, gateway: str, auth: dict, content: str, **extra: object
) -> httpx.Response:
    body = {"model": "mock-a", "messages": [{"role": "user", "content": content}], **extra}
    return await client.post(f"{gateway}/v1/chat/completions", json=body, headers=auth)


async def breaker_state(client: httpx.AsyncClient, gateway: str, provider: str) -> str:
    resp = await client.get(f"{gateway}/admin/providers", headers=ADMIN)
    return resp.json()["breakers"][provider]["state"]


async def wait_healthy(client: httpx.AsyncClient, timeout_s: float = 60) -> float:
    """Wait until every gateway's /healthz is 200. Returns seconds waited."""
    loop = asyncio.get_running_loop()
    start = loop.time()
    while loop.time() - start < timeout_s:
        try:
            codes = [(await client.get(f"{g}/healthz")).status_code for g in GATEWAYS]
            if codes == [200, 200]:
                return loop.time() - start
        except httpx.HTTPError:
            pass
        await asyncio.sleep(0.25)
    raise TimeoutError("gateways did not become healthy")


def batch_file(n: int, prefix: str = "c") -> str:
    return "\n".join(
        json.dumps(
            {
                "custom_id": f"{prefix}{i}",
                "messages": [{"role": "user", "content": f"{prefix} {i}"}],
                "max_tokens": 20,
            }
        )
        for i in range(n)
    )


async def wait_batch(
    client: httpx.AsyncClient, auth: dict, job_id: str, min_done: int = 0, timeout_s: float = 150
) -> dict:
    """Poll until the job is completed (or, with min_done, until that many chunks are done)."""
    loop = asyncio.get_running_loop()
    start = loop.time()
    while loop.time() - start < timeout_s:
        try:
            status = (await client.get(f"{GATEWAYS[0]}/v1/batches/{job_id}", headers=auth)).json()
            if (min_done and status["chunks"]["done"] >= min_done) or (
                not min_done and status["status"] == "completed"
            ):
                return status
        except (httpx.HTTPError, KeyError):
            pass
        await asyncio.sleep(0.25)
    raise TimeoutError(f"batch {job_id} did not reach the expected state")


async def exactly_once(job_id: str) -> dict:
    """Result rows, distinct custom ids and ledger rows for a job."""
    conn = await asyncpg.connect(DATABASE_URL)
    try:
        row = await conn.fetchrow(
            "SELECT count(*) AS results, count(DISTINCT custom_id) AS distinct_ids, "
            "count(*) FILTER (WHERE status = 'ok') AS ok "
            "FROM batch_results WHERE job_id = $1::uuid",
            job_id,
        )
        ledger = await conn.fetchval(
            "SELECT count(*) FROM usage_events WHERE request_id LIKE $1", f"batch-{job_id}-%"
        )
    finally:
        await conn.close()
    return {**dict(row), "ledger": ledger}

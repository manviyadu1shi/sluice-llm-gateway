"""`make bench`: measure the running stack and write docs/benchmarks.md.

Every number in the report is produced by this script during the run; nothing is
typed in by hand. All traffic goes to the MOCK provider (an instant echo), so
the numbers describe the gateway and batch system, not any real model.

Sections:
  1. Mixed load (Locust, the three seed teams, both gateway replicas): throughput
     and latency percentiles.
  2. Gateway overhead: the same request sent straight to mock-a and through the
     gateway, at the same concurrency; overhead = difference per percentile.
  3. Injected provider failures: success rate with fallback on (model mock-a, chain
     mock-a -> mock-b -> ollama) versus off (model mock-a-direct: same provider,
     empty chain; retries and circuit breaker still active).
  4. Batch fairness: a small job arriving behind a big one, fair vs fifo scheduler.
"""

import asyncio
import json
import os
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

import httpx

from loadtest import batch_fairness, report
from loadtest.measure import run_requests, summarize

ROOT = Path(__file__).resolve().parent.parent
GATEWAYS = ["http://localhost:8000", "http://localhost:8001"]
MOCK_A, MOCK_B = "http://localhost:8101", "http://localhost:8102"
ADMIN = {"X-Admin-Key": os.getenv("ADMIN_API_KEY", "dev-admin-key")}

LOCUST_USERS, LOCUST_SECONDS = 50, 30
OVERHEAD_REQUESTS, OVERHEAD_CONCURRENCY, WARMUP = 2000, 10, 100
FAILURE_REQUESTS, FAILURE_CONCURRENCY = 300, 10
SCENARIOS = [
    ("No injected failure", {}),
    ("mock-a down (HTTP 503 on every call)", {"down": True}),
    ("mock-a fails 30% of calls (HTTP 500)", {"error_rate": 0.3}),
    ("mock-a rate-limits every call (HTTP 429)", {"rate_limit_rate": 1.0}),
]


def body(content: str, model: str = "mock-a") -> dict:
    return {"model": model, "messages": [{"role": "user", "content": content}], "max_tokens": 50}


async def new_key(client: httpx.AsyncClient) -> dict[str, str]:
    team = await client.post(
        f"{GATEWAYS[0]}/admin/teams",
        headers=ADMIN,
        json={
            "name": f"bench-{uuid.uuid4().hex[:8]}",
            "tokens_per_minute": 50_000_000,
            "monthly_token_budget": 10_000_000_000,
        },
    )
    key = await client.post(
        f"{GATEWAYS[0]}/admin/keys", headers=ADMIN, json={"team_id": team.json()["id"]}
    )
    return {"Authorization": f"Bearer {key.json()['key']}"}


async def reset_providers(client: httpx.AsyncClient) -> None:
    for url in (MOCK_A, MOCK_B):
        await client.post(f"{url}/admin/behavior", json={})
    for url in GATEWAYS:
        await client.post(f"{url}/admin/providers/reset", headers=ADMIN)


def run_locust() -> dict:
    with tempfile.TemporaryDirectory() as tmp:
        out = Path(tmp) / "locust.json"
        cmd = [
            sys.executable, "-m", "locust", "-f", "loadtest/locustfile.py", "--headless",
            "-u", str(LOCUST_USERS), "-r", str(LOCUST_USERS), "-t", f"{LOCUST_SECONDS}s",
            "--host", GATEWAYS[0], "--json-file", str(out.with_suffix("")), "--only-summary",
        ]  # fmt: skip
        env = {**os.environ, "PYTHONPATH": str(ROOT)}
        subprocess.run(cmd, cwd=ROOT, env=env, check=True, capture_output=True)
        return report.locust_rows(json.loads(out.read_text()))


async def measure_overhead(client: httpx.AsyncClient) -> dict:
    auth = await new_key(client)

    async def direct(i: int) -> httpx.Response:
        return await client.post(f"{MOCK_A}/v1/chat/completions", json=body(f"overhead {i}"))

    async def via_gateway(i: int) -> httpx.Response:
        url = f"{GATEWAYS[0]}/v1/chat/completions"
        return await client.post(url, json=body(f"overhead {i}"), headers=auth)

    results = {}
    for name, send in (("direct", direct), ("gateway", via_gateway)):
        await run_requests(send, WARMUP, OVERHEAD_CONCURRENCY)
        samples, wall = await run_requests(send, OVERHEAD_REQUESTS, OVERHEAD_CONCURRENCY)
        results[name] = summarize(samples, wall)
    return results


async def measure_failures(client: httpx.AsyncClient) -> list[dict]:
    auth = await new_key(client)
    rows = []
    for label, behavior in SCENARIOS:
        for fallback, model in (("on", "mock-a"), ("off", "mock-a-direct")):
            await reset_providers(client)
            await client.post(f"{MOCK_A}/admin/behavior", json=behavior)
            await client.post(f"{MOCK_A}/admin/stats/reset")

            async def send(i: int, model: str = model) -> httpx.Response:
                url = f"{GATEWAYS[i % 2]}/v1/chat/completions"
                return await client.post(url, json=body(f"failure {i}", model), headers=auth)

            samples, wall = await run_requests(send, FAILURE_REQUESTS, FAILURE_CONCURRENCY)
            reached = (await client.get(f"{MOCK_A}/admin/stats")).json()["requests"]
            rows.append(
                {
                    "scenario": label,
                    "fallback": fallback,
                    "model": model,
                    "calls_reaching_mock_a": reached,
                    **summarize(samples, wall),
                }
            )
    await reset_providers(client)
    return rows


def set_scheduler(mode: str) -> None:
    env = {**os.environ, "SCHEDULER_MODE": mode}
    subprocess.run(
        ["docker", "compose", "up", "-d", "--wait", "worker"],
        cwd=ROOT,
        env=env,
        check=True,
        capture_output=True,
    )


async def main() -> None:
    started = time.monotonic()
    results: dict = {"environment": report.environment(GATEWAYS[0])}
    async with httpx.AsyncClient(timeout=60, limits=httpx.Limits(max_connections=100)) as client:
        await reset_providers(client)
        print("1/4 mixed load with Locust ...", flush=True)
        results["locust"] = run_locust()
        results["locust_config"] = {"users": LOCUST_USERS, "seconds": LOCUST_SECONDS}
        print("2/4 gateway overhead ...", flush=True)
        results["overhead"] = await measure_overhead(client)
        print("3/4 injected provider failures ...", flush=True)
        results["failures"] = await measure_failures(client)
    print("4/4 batch fairness (fair, then fifo) ...", flush=True)
    try:
        set_scheduler("fair")
        results["fairness_fair"] = await batch_fairness.run_scenario()
        set_scheduler("fifo")
        results["fairness_fifo"] = await batch_fairness.run_scenario()
    finally:
        set_scheduler("fair")

    results["bench_seconds"] = time.monotonic() - started
    out = ROOT / "docs" / "benchmarks.md"
    out.parent.mkdir(exist_ok=True)
    out.write_text(report.render(results))
    print(f"wrote {out.relative_to(ROOT)}")


if __name__ == "__main__":
    asyncio.run(main())

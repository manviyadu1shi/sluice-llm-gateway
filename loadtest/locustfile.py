"""Locust load test: the three fake teams sending requests at the same time.

    heavy       sends continuously (3 of every 5 simulated users)
    light       sends a request every 0.2-0.5 s
    tiny-quota  sends a request every 0.2-0.5 s with a 600 tokens/minute limit,
                so once its allowance is spent some requests are refused with 429

About a fifth of requests repeat one of five temperature-0 prompts, so some are
served by the cache. Users are spread over both gateway replicas.

Teams and keys are created at start-up from config/teams.seed.yaml through the
admin API, so this runs against a fresh stack. Interactive UI:
    PYTHONPATH=. uv run locust -f loadtest/locustfile.py --host http://localhost:8000
`make bench` runs it headless and records the numbers.

A 429 for tiny-quota is the quota working, so it is counted as a success under
the name "chat [tiny-quota] 429 (quota)" rather than as a failure.
"""

import asyncio
import itertools
import os
import random

from locust import HttpUser, between, constant, events, task

from gateway.seed import ensure_teams_and_keys

GATEWAYS = os.getenv("GATEWAY_URLS", "http://localhost:8000,http://localhost:8001").split(",")
ADMIN_KEY = os.getenv("ADMIN_API_KEY", "dev-admin-key")
MODEL = os.getenv("LOADTEST_MODEL", "mock-a")
CACHED_PROMPTS = [f"Frequently asked question number {i}" for i in range(5)]

KEYS: dict[str, str] = {}
_gateway_cycle = itertools.cycle(GATEWAYS)


@events.test_start.add_listener
def create_teams(environment, **_kwargs) -> None:  # noqa: ANN001
    KEYS.update(asyncio.run(ensure_teams_and_keys(GATEWAYS[0], ADMIN_KEY)))


class TeamUser(HttpUser):
    abstract = True
    team = ""

    def on_start(self) -> None:
        self.client.base_url = next(_gateway_cycle)  # alternate users between replicas
        self.headers = {"Authorization": f"Bearer {KEYS[self.team]}"}

    @task(4)
    def fresh_prompt(self) -> None:
        self._chat(f"{self.team} question {random.randint(0, 10**9)}", temperature=None)

    @task(1)
    def repeated_prompt(self) -> None:
        self._chat(random.choice(CACHED_PROMPTS), temperature=0)

    def _chat(self, content: str, temperature: float | None) -> None:
        body: dict = {
            "model": MODEL,
            "messages": [{"role": "user", "content": content}],
            "max_tokens": 50,
        }
        if temperature is not None:
            body["temperature"] = temperature
        name = f"chat [{self.team}]"
        with self.client.post(
            "/v1/chat/completions",
            json=body,
            headers=self.headers,
            name=name,
            catch_response=True,
        ) as resp:
            if resp.status_code == 200:
                resp.success()
            elif resp.status_code == 429 and self.team == "tiny-quota":
                resp.request_meta["name"] = f"{name} 429 (quota)"
                resp.success()
            else:
                resp.failure(f"HTTP {resp.status_code}")


class HeavyTeam(TeamUser):
    team = "heavy"
    weight = 3
    wait_time = constant(0)


class LightTeam(TeamUser):
    team = "light"
    weight = 1
    wait_time = between(0.2, 0.5)


class TinyQuotaTeam(TeamUser):
    team = "tiny-quota"
    weight = 1
    wait_time = between(0.2, 0.5)

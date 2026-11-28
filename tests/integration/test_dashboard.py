"""Each dashboard page renders against the live stack without errors and shows data.

Uses Streamlit's AppTest, which runs a page script in-process (no browser). The
pages read Postgres on localhost:5433 and Redis on localhost:6380 (the defaults
in dashboard/data.py), and the Playground sends a real request to the gateway.
"""

import httpx
import pytest
from streamlit.testing.v1 import AppTest

from tests.integration.conftest import TeamKey, create_team_key

PAGE = "from dashboard.views import {name}\n{name}.render()\n"


def run_page(name: str) -> AppTest:
    at = AppTest.from_string(PAGE.format(name=name), default_timeout=30)
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    return at


@pytest.fixture
async def traffic(gateway: httpx.AsyncClient) -> TeamKey:
    team = await create_team_key(gateway)
    body = {"model": "mock-a", "messages": [{"role": "user", "content": "hi"}]}
    for _ in range(3):
        r = await gateway.post(
            "/v1/chat/completions", json=body, headers={"Authorization": f"Bearer {team.key}"}
        )
        assert r.status_code == 200
    return team


def test_overview_shows_metrics_and_team_table(traffic: TeamKey) -> None:
    at = run_page("overview")
    labels = [m.label for m in at.metric]
    assert labels == ["Requests", "Tokens", "Simulated cost", "Cache hit rate", "Rejected (429)"]
    assert int(at.metric[0].value.replace(",", "")) >= 3
    assert any("simulated" in c.value.lower() for c in at.caption)
    assert len(at.dataframe) >= 1


def test_providers_shows_breakers_from_every_process(traffic: TeamKey) -> None:
    at = run_page("providers")
    breakers = at.dataframe[0].value
    processes = set(breakers["process"])
    assert any(p.startswith("gateway-") for p in processes)
    assert any(p.startswith("worker-") for p in processes)
    assert {"mock-a", "mock-b", "ollama"} <= set(breakers["provider"])
    attempts = at.dataframe[1].value
    assert attempts.set_index("provider").loc["mock-a", "attempts"] >= 3


def test_jobs_page_renders() -> None:
    at = run_page("jobs")
    assert at.title[0].value == "Jobs"


def test_playground_sends_a_request_through_the_gateway(traffic: TeamKey) -> None:
    at = run_page("playground")
    at.text_input[0].input(traffic.key)
    at.button[0].click()
    at.run()
    assert not at.exception
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["HTTP status"] == "200"
    assert metrics["Provider"] in ("mock-a", "mock-b", "cache")

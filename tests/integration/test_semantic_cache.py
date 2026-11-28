"""Semantic cache through the real gateway (restarted with SEMANTIC_CACHE=true for
these tests, and restored to the default afterwards). Needs the host Ollama with
nomic-embed-text.

The key property: a team can never receive another team's cached answer, not even
for a word-for-word identical prompt (similarity 1.0).
"""

import os
import subprocess
from collections.abc import Iterator
from pathlib import Path

import asyncpg
import httpx
import pytest

from tests.integration.conftest import TeamKey, create_team_key, wait_for_event

ROOT = Path(__file__).resolve().parents[2]
# A paraphrase pair measured at 0.9929 in docs/semantic-cache-eval.md, well above 0.95.
QUESTION = "How many days are there in a leap year?"
PARAPHRASE = "How many days does a leap year have?"


def restart_gateways(semantic: bool) -> None:
    env = {k: v for k, v in os.environ.items() if k != "SEMANTIC_CACHE"}
    if semantic:
        env["SEMANTIC_CACHE"] = "true"
    subprocess.run(
        ["docker", "compose", "up", "-d", "--wait", "gateway"],
        cwd=ROOT,
        env=env,
        check=True,
        capture_output=True,
    )


@pytest.fixture(scope="module", autouse=True)
def semantic_cache_on() -> Iterator[None]:
    restart_gateways(semantic=True)
    yield
    restart_gateways(semantic=False)


async def ask(
    gateway: httpx.AsyncClient, team: TeamKey, text: str, **extra: object
) -> httpx.Response:
    body = {
        "model": "mock-a",
        "messages": [{"role": "user", "content": text}],
        "temperature": 0,
        "max_tokens": 50,
        **extra,
    }
    resp = await gateway.post(
        "/v1/chat/completions", json=body, headers={"Authorization": f"Bearer {team.key}"}
    )
    assert resp.status_code == 200, resp.text
    return resp


async def test_paraphrase_is_served_from_the_semantic_cache(
    gateway: httpx.AsyncClient, db: asyncpg.Connection, mock_a: httpx.AsyncClient
) -> None:
    team = await create_team_key(gateway)
    first = await ask(gateway, team, QUESTION)
    second = await ask(gateway, team, PARAPHRASE)

    assert first.headers["X-Cache"] == "MISS"
    assert (second.headers["X-Cache"], second.headers["X-Provider"]) == ("SEMANTIC-HIT", "cache")
    assert float(second.headers["X-Semantic-Similarity"]) > 0.95
    assert second.json() == first.json()  # the cached answer, unchanged

    row = await wait_for_event(db, second.headers["X-Request-Id"])
    assert (row["provider"], row["cache_hit"], row["cost_usd"]) == ("semantic-cache", True, 0)


async def test_a_team_never_receives_another_teams_cached_answer(
    gateway: httpx.AsyncClient, mock_a: httpx.AsyncClient
) -> None:
    team_a = await create_team_key(gateway)
    team_b = await create_team_key(gateway)

    a_answer = await ask(gateway, team_a, QUESTION)
    assert (await ask(gateway, team_a, QUESTION)).headers["X-Cache"] == "HIT"  # A's cache works

    # Team B: word-for-word the same prompt (similarity 1.0) must still miss.
    b_answer = await ask(gateway, team_b, QUESTION)
    assert b_answer.headers["X-Cache"] == "MISS"
    assert b_answer.headers["X-Provider"] == "mock-a"
    assert b_answer.json()["id"] != a_answer.json()["id"]

    # Team B's paraphrase hits, but only B's own earlier answer.
    b_paraphrase = await ask(gateway, team_b, PARAPHRASE)
    assert b_paraphrase.headers["X-Cache"] == "SEMANTIC-HIT"
    assert b_paraphrase.json()["id"] == b_answer.json()["id"]
    assert b_paraphrase.json()["id"] != a_answer.json()["id"]

    # And a third team with no history gets nothing from either.
    team_c = await create_team_key(gateway)
    c_paraphrase = await ask(gateway, team_c, PARAPHRASE)
    assert c_paraphrase.headers["X-Cache"] == "MISS"
    assert c_paraphrase.json()["id"] not in (a_answer.json()["id"], b_answer.json()["id"])


async def test_same_question_under_a_different_system_prompt_does_not_match(
    gateway: httpx.AsyncClient, mock_a: httpx.AsyncClient
) -> None:
    team = await create_team_key(gateway)
    await ask(gateway, team, QUESTION)
    body_messages = [
        {"role": "system", "content": "Answer in French."},
        {"role": "user", "content": PARAPHRASE},
    ]
    resp = await gateway.post(
        "/v1/chat/completions",
        json={"model": "mock-a", "messages": body_messages, "temperature": 0, "max_tokens": 50},
        headers={"Authorization": f"Bearer {team.key}"},
    )
    assert resp.headers["X-Cache"] == "MISS"


async def test_only_temperature_zero_is_cached(
    gateway: httpx.AsyncClient, mock_a: httpx.AsyncClient
) -> None:
    team = await create_team_key(gateway)
    await ask(gateway, team, QUESTION, temperature=0.7)
    resp = await ask(gateway, team, PARAPHRASE, temperature=0.7)
    assert resp.headers["X-Cache"] == "BYPASS"

"""Measure the semantic cache's false-hit rate: `make semantic-eval`.

Dataset: loadtest/semantic_pairs.jsonl, prompt pairs labelled "same" (a
paraphrase: reusing the answer is correct) or "different" (reusing the answer
would be wrong; many are deliberate near-misses with one fact changed).

Two measurements, both written to docs/semantic-cache-eval.md:
  1. Offline: embed every pair with the gateway's own Embedder (nomic-embed-text
     via the host Ollama), then sweep the threshold. A pair counts as a cache
     hit when similarity is strictly above the threshold, as in the gateway.
  2. End to end: restart the gateways with SEMANTIC_CACHE=true, and for each pair
     use a fresh team to send prompt A, then prompt B, recording X-Cache for B.
     Gateways are restarted with the default setting afterwards.

Needs `make up` and Ollama running on the host with nomic-embed-text pulled.
"""

import asyncio
import json
import os
import subprocess
import uuid
from pathlib import Path

import httpx
import numpy as np

from core.semantic_cache import EMBED_PREFIX, Embedder
from loadtest import report, semantic_report

ROOT = Path(__file__).resolve().parent.parent
PAIRS_FILE = Path(__file__).with_name("semantic_pairs.jsonl")
OLLAMA = os.getenv("EVAL_OLLAMA_URL", "http://localhost:11434/v1")
GATEWAY = "http://localhost:8000"
ADMIN = {"X-Admin-Key": os.getenv("ADMIN_API_KEY", "dev-admin-key")}
CONFIGURED = 0.95
THRESHOLDS = [round(0.80 + i * 0.01, 2) for i in range(20)]  # 0.80 ... 0.99


def load_pairs() -> list[dict]:
    return [json.loads(line) for line in PAIRS_FILE.read_text().splitlines() if line.strip()]


async def similarities(pairs: list[dict], prefix: str) -> list[float]:
    async with httpx.AsyncClient() as http:
        embedder = Embedder(http, OLLAMA, prefix=prefix, timeout_s=120)
        a = await embedder.embed([p["a"] for p in pairs])
        b = await embedder.embed([p["b"] for p in pairs])
    return [float(x) for x in np.sum(a * b, axis=1)]


def sweep(pairs: list[dict], sims: list[float]) -> list[dict]:
    same = [s for p, s in zip(pairs, sims, strict=True) if p["label"] == "same"]
    diff = [s for p, s in zip(pairs, sims, strict=True) if p["label"] == "different"]
    rows = []
    for t in sorted({*THRESHOLDS, CONFIGURED}):
        hits = sum(s > t for s in same)
        false_hits = sum(s > t for s in diff)
        rows.append(
            {
                "threshold": t,
                "false_hits": false_hits,
                "false_hit_rate": false_hits / len(diff),
                "paraphrase_hits": hits,
                "paraphrase_hit_rate": hits / len(same),
                "wrong_share_of_hits": false_hits / (hits + false_hits) if hits + false_hits else 0,
            }
        )
    return rows


def set_semantic_cache(enabled: bool) -> None:
    env = {k: v for k, v in os.environ.items() if k != "SEMANTIC_CACHE"}
    if enabled:
        env["SEMANTIC_CACHE"] = "true"
    subprocess.run(
        ["docker", "compose", "up", "-d", "--wait", "gateway"],
        cwd=ROOT,
        env=env,
        check=True,
        capture_output=True,
    )


async def end_to_end(pairs: list[dict]) -> list[dict]:
    """Prompt A then prompt B through the real gateway, a fresh team per pair."""
    set_semantic_cache(True)
    out = []
    try:
        async with httpx.AsyncClient(base_url=GATEWAY, timeout=60) as client:
            for i, pair in enumerate(pairs):
                team = await client.post(
                    "/admin/teams",
                    headers=ADMIN,
                    json={
                        "name": f"semeval-{uuid.uuid4().hex[:8]}",
                        "tokens_per_minute": 100_000,
                        "monthly_token_budget": 1_000_000,
                    },
                )
                key = await client.post(
                    "/admin/keys", headers=ADMIN, json={"team_id": team.json()["id"]}
                )
                auth = {"Authorization": f"Bearer {key.json()['key']}"}
                results = []
                for text in (pair["a"], pair["b"]):
                    body = {
                        "model": "mock-a",
                        "messages": [{"role": "user", "content": text}],
                        "temperature": 0,
                        "max_tokens": 50,
                    }
                    r = await client.post("/v1/chat/completions", json=body, headers=auth)
                    r.raise_for_status()
                    results.append(r)
                first, second = results
                out.append(
                    {
                        "index": i,
                        "first_cache": first.headers["X-Cache"],
                        "second_cache": second.headers["X-Cache"],
                        "similarity_header": second.headers.get("X-Semantic-Similarity"),
                        "second_answer": second.json()["choices"][0]["message"]["content"],
                    }
                )
    finally:
        set_semantic_cache(False)
    return out


async def main() -> None:
    pairs = load_pairs()
    print(f"{len(pairs)} pairs; embedding with prefix {EMBED_PREFIX!r} and without ...")
    sims = await similarities(pairs, EMBED_PREFIX)
    sims_no_prefix = await similarities(pairs, "")
    print("end to end through the gateway (SEMANTIC_CACHE=true) ...")
    e2e = await end_to_end(pairs)
    results = {
        "environment": report.environment(GATEWAY),
        "pairs": pairs,
        "sims": sims,
        "sims_no_prefix": sims_no_prefix,
        "sweep": sweep(pairs, sims),
        "sweep_no_prefix": sweep(pairs, sims_no_prefix),
        "e2e": e2e,
        "configured": CONFIGURED,
        "thresholds": THRESHOLDS,
    }
    out = ROOT / "docs" / "semantic-cache-eval.md"
    out.write_text(semantic_report.render(results))
    print(f"wrote {out.relative_to(ROOT)}")


if __name__ == "__main__":
    asyncio.run(main())

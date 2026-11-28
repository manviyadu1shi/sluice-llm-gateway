"""Read-only data access for the dashboard: Postgres via asyncpg, Redis via redis-py.

Streamlit runs each page as a plain (synchronous) script, so Postgres queries are
wrapped in `asyncio.run`, opening one short connection per query. That is
simple and fast enough for a page that refreshes every few seconds; the
dashboard never writes anything.
"""

import asyncio
import json
import os
import time
from datetime import timedelta
from typing import Any

import asyncpg
import redis
import streamlit as st

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://sluice:sluice@localhost:5433/sluice")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6380/0")
GATEWAY_URL = os.getenv("GATEWAY_URL", "http://localhost:8000")
STATS_MINUTES = 15


def query(sql: str, *args: Any) -> list[dict[str, Any]]:
    async def run() -> list[asyncpg.Record]:
        conn = await asyncpg.connect(DATABASE_URL, timeout=5)
        try:
            return await conn.fetch(sql, *args)
        finally:
            await conn.close()

    return [dict(r) for r in asyncio.run(run())]


@st.cache_resource
def redis_client() -> redis.Redis:
    return redis.Redis.from_url(REDIS_URL, decode_responses=True, socket_timeout=2)


def team_names() -> dict[str, str]:
    return {str(r["id"]): r["name"] for r in query("SELECT id, name FROM teams")}


def breaker_snapshots() -> list[dict[str, Any]]:
    """One row per (process, provider) from the snapshots gateways and workers publish."""
    r = redis_client()
    rows = []
    for key in sorted(r.scan_iter("sluice:breakers:*")):
        raw = r.get(key)
        if not raw:
            continue
        snap = json.loads(raw)
        instance, at = snap.pop("instance"), snap.pop("at")
        for provider, state in snap.items():
            rows.append(
                {"process": instance, "provider": provider, "age_s": time.time() - at, **state}
            )
    return rows


def attempt_stats(minutes: int = STATS_MINUTES) -> dict[str, dict[str, Any]]:
    """Per provider: attempt outcome counts over the last `minutes`, plus latency samples."""
    r = redis_client()
    now_minute = int(time.time() // 60)
    out: dict[str, dict[str, Any]] = {}
    providers = {k.split(":")[2] for k in r.scan_iter("sluice:pstats:*")}
    providers |= {k.split(":")[2] for k in r.scan_iter("sluice:plat:*")}
    for provider in sorted(providers):
        counts: dict[str, int] = {}
        for minute in range(now_minute - minutes + 1, now_minute + 1):
            for outcome, n in r.hgetall(f"sluice:pstats:{provider}:{minute}").items():
                counts[outcome] = counts.get(outcome, 0) + int(n)
        latencies = [float(x) for x in r.lrange(f"sluice:plat:{provider}", 0, -1)]
        out[provider] = {"counts": counts, "latencies": latencies}
    return out


def scheduler_state() -> list[dict[str, Any]]:
    r = redis_client()
    queued = {k: int(v) for k, v in r.hgetall("sluice:batch:queued").items()}
    counters = {k: float(v) for k, v in r.hgetall("sluice:batch:vtc").items()}
    names = team_names()
    weights = {
        str(row["id"]): row["scheduling_weight"]
        for row in query("SELECT id, scheduling_weight FROM teams")
    }
    # Teams with waiting work first, then by name.
    teams = sorted(set(queued) | set(counters), key=lambda t: (-queued.get(t, 0), names.get(t, t)))
    return [
        {
            "team": names.get(t, t),
            "chunks waiting": queued.get(t, 0),
            "weight": weights.get(t),
            "fair-share counter": round(counters.get(t, 0.0)),
        }
        for t in teams
    ]


def window(label: str) -> timedelta:
    return {
        "Last 15 minutes": timedelta(minutes=15),
        "Last hour": timedelta(hours=1),
        "Last 24 hours": timedelta(hours=24),
        "Last 30 days": timedelta(days=30),
    }[label]

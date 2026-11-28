"""Exact-match response cache in Redis.

Only deterministic requests are cached: temperature exactly 0 and not streamed.
The key is a SHA-256 of everything that shapes the answer: team id, model,
normalised messages, temperature, max_tokens, and any other request parameters
(tools, top_p, ...). The team id is always part of the key, so one team can never
read another team's cached answer. Entries expire after an hour.

Cache errors are never fatal: if Redis misbehaves the request is a plain miss.
"""

import hashlib
import json
import logging
from typing import Any

from redis.asyncio import Redis
from redis.exceptions import RedisError

logger = logging.getLogger(__name__)

CACHE_PREFIX = "sluice:cache:"
NOT_PART_OF_KEY = {"model", "messages", "temperature", "max_tokens", "stream", "stream_options"}


def is_cacheable(temperature: float | None, stream: bool) -> bool:
    return temperature == 0 and not stream


def normalize_messages(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Keep what affects the answer, trim surrounding whitespace from text."""
    out = []
    for m in messages:
        content = m.get("content")
        if isinstance(content, str):
            content = content.strip()
        item = {"role": m.get("role"), "content": content}
        if m.get("name"):
            item["name"] = m["name"]
        out.append(item)
    return out


def make_cache_key(
    team_id: str,
    model: str,
    messages: list[dict[str, Any]],
    temperature: float,
    max_tokens: int | None,
    other_params: dict[str, Any] | None = None,
) -> str:
    params = {k: v for k, v in (other_params or {}).items() if k not in NOT_PART_OF_KEY}
    material = json.dumps(
        {
            "team": team_id,
            "model": model,
            "messages": normalize_messages(messages),
            "temperature": float(temperature),
            "max_tokens": max_tokens,
            "params": params,
        },
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return CACHE_PREFIX + hashlib.sha256(material.encode()).hexdigest()


class ResponseCache:
    def __init__(self, redis: Redis, ttl_s: int = 3600) -> None:
        self._redis = redis
        self.ttl_s = ttl_s

    async def get(self, key: str) -> dict[str, Any] | None:
        try:
            raw = await self._redis.get(key)
        except (RedisError, OSError) as exc:
            logger.warning("cache get failed (%s); treating as miss", exc)
            return None
        if raw is None:
            return None
        try:
            return json.loads(raw)
        except ValueError:
            return None

    async def set(self, key: str, data: dict[str, Any]) -> None:
        try:
            await self._redis.set(key, json.dumps(data), ex=self.ttl_s)
        except (RedisError, OSError) as exc:
            logger.warning("cache set failed (%s)", exc)

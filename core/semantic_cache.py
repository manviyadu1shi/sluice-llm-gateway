"""Semantic cache: reuse an answer when a new prompt *means* the same as a cached one.

Off unless SEMANTIC_CACHE=true. Consulted only after the exact cache misses, and
only for the same requests the exact cache accepts (temperature 0, not streamed).

What is compared:
  * Only the LAST user message is embedded (nomic-embed-text, via Ollama).
  * Everything else that shapes the answer must match EXACTLY, through a
    fingerprint: model, the earlier messages (system prompt and history),
    max_tokens and any other request parameters. So "same question, different
    system prompt" can never match.

Where entries live: one Redis list per team, `sluice:semcache:<team_id>`, newest
first, trimmed to the 500 most recent entries and expiring an hour after the
last write. A lookup reads only the caller's own list, so isolation between
teams does not depend on the similarity maths at all: another team's entries
are never even loaded.

A hit needs cosine similarity strictly above the threshold (0.95 by default). Vectors are
normalised to length 1 when created, so cosine similarity is a dot product.
Any failure (Ollama down, Redis error) is treated as a miss.
"""

import base64
import hashlib
import json
import logging
import time
from dataclasses import dataclass
from typing import Any

import httpx
import numpy as np
from redis.asyncio import Redis
from redis.exceptions import RedisError

from core.cache import NOT_PART_OF_KEY, normalize_messages

logger = logging.getLogger(__name__)

KEY_PREFIX = "sluice:semcache:"
EMBED_MODEL = "nomic-embed-text"
# nomic-embed-text is trained with task prefixes; both sides of a comparison use the same one.
EMBED_PREFIX = "search_query: "


def last_user_text(messages: list[dict[str, Any]]) -> str | None:
    """The text to embed: the final message, if it is a plain-text user message."""
    if not messages:
        return None
    last = messages[-1]
    content = last.get("content")
    if last.get("role") != "user" or not isinstance(content, str) or not content.strip():
        return None
    return content.strip()


def fingerprint(
    model: str,
    messages: list[dict[str, Any]],
    max_tokens: int | None,
    other_params: dict[str, Any] | None = None,
) -> str:
    """Hash of everything except the last message's text; must match exactly for a hit."""
    params = {k: v for k, v in (other_params or {}).items() if k not in NOT_PART_OF_KEY}
    material = json.dumps(
        {
            "model": model,
            "context": normalize_messages(messages[:-1]),
            "max_tokens": max_tokens,
            "params": params,
        },
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(material.encode()).hexdigest()


class Embedder:
    """Calls Ollama's OpenAI-compatible /v1/embeddings endpoint."""

    def __init__(
        self,
        http: httpx.AsyncClient,
        base_url: str,
        model: str = EMBED_MODEL,
        prefix: str = EMBED_PREFIX,
        timeout_s: float = 5.0,
    ) -> None:
        self.http = http
        self.url = f"{base_url.rstrip('/')}/embeddings"
        self.model = model
        self.prefix = prefix
        self.timeout_s = timeout_s

    async def embed(self, texts: list[str]) -> np.ndarray:
        """One unit-length float32 row per text."""
        resp = await self.http.post(
            self.url,
            json={"model": self.model, "input": [self.prefix + t for t in texts]},
            timeout=self.timeout_s,
        )
        resp.raise_for_status()
        vectors = np.array([d["embedding"] for d in resp.json()["data"]], dtype=np.float32)
        return vectors / np.linalg.norm(vectors, axis=1, keepdims=True)


@dataclass(frozen=True)
class SemanticHit:
    response: dict[str, Any]
    similarity: float


class SemanticCache:
    def __init__(
        self,
        redis: Redis,
        threshold: float = 0.95,
        max_entries: int = 500,
        ttl_s: int = 3600,
    ) -> None:
        self.redis = redis
        self.threshold = threshold
        self.max_entries = max_entries
        self.ttl_s = ttl_s

    @staticmethod
    def key(team_id: str) -> str:
        return KEY_PREFIX + team_id

    async def lookup(self, team_id: str, fp: str, vector: np.ndarray) -> SemanticHit | None:
        """Best match among this team's recent entries with the same fingerprint."""
        try:
            raw = await self.redis.lrange(self.key(team_id), 0, self.max_entries - 1)
        except (RedisError, OSError) as exc:
            logger.warning("semantic cache lookup failed (%s); treating as miss", exc)
            return None
        now = time.time()
        candidates = []
        for item in raw:
            entry = json.loads(item)
            if entry["fp"] == fp and now - entry["at"] <= self.ttl_s:
                candidates.append(entry)
        if not candidates:
            return None
        matrix = np.stack(
            [np.frombuffer(base64.b64decode(e["vec"]), dtype=np.float32) for e in candidates]
        )
        similarities = matrix @ vector
        best = int(np.argmax(similarities))
        similarity = float(similarities[best])
        if similarity <= self.threshold:  # "above the threshold": equal is a miss
            return None
        return SemanticHit(candidates[best]["response"], similarity)

    async def store(
        self, team_id: str, fp: str, vector: np.ndarray, response: dict[str, Any]
    ) -> None:
        entry = {
            "fp": fp,
            "at": time.time(),
            "vec": base64.b64encode(vector.astype(np.float32).tobytes()).decode(),
            "response": response,
        }
        key = self.key(team_id)
        try:
            async with self.redis.pipeline(transaction=True) as pipe:
                pipe.lpush(key, json.dumps(entry))
                pipe.ltrim(key, 0, self.max_entries - 1)
                pipe.expire(key, self.ttl_s)
                await pipe.execute()
        except (RedisError, OSError) as exc:
            logger.warning("semantic cache store failed (%s)", exc)

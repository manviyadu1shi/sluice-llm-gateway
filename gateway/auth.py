"""API key creation and request authentication.

Team keys look like `gw_<random>`. Only their SHA-256 hash is stored, so a
database leak does not leak usable keys; the plain key is shown once at creation.
SHA-256 (not bcrypt) is fine here because the keys are long random strings, not
human passwords, so brute-forcing the hash is infeasible and lookups stay fast.
"""

import hashlib
import hmac
import secrets
from dataclasses import dataclass

from fastapi import Header, HTTPException, Request

KEY_PREFIX = "gw_"
DISPLAY_PREFIX_LEN = 10


@dataclass(frozen=True)
class Caller:
    team_id: str
    key_id: str
    tokens_per_minute: int
    monthly_token_budget: int


def generate_api_key() -> str:
    return KEY_PREFIX + secrets.token_urlsafe(32)


def hash_api_key(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


def display_prefix(key: str) -> str:
    return key[:DISPLAY_PREFIX_LEN]


def _bearer_token(authorization: str | None) -> str | None:
    if not authorization:
        return None
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() != "bearer" or not token.strip():
        return None
    return token.strip()


async def require_api_key(
    request: Request, authorization: str | None = Header(default=None)
) -> Caller:
    """FastAPI dependency: resolve `Authorization: Bearer gw_...` to a team."""
    token = _bearer_token(authorization)
    if token is None or not token.startswith(KEY_PREFIX):
        raise HTTPException(status_code=401, detail="missing or malformed API key")
    row = await request.app.state.db.fetchrow(
        """
        SELECT k.id, k.team_id, t.tokens_per_minute, t.monthly_token_budget
        FROM api_keys k JOIN teams t ON t.id = k.team_id
        WHERE k.key_hash = $1 AND k.revoked_at IS NULL
        """,
        hash_api_key(token),
    )
    if row is None:
        raise HTTPException(status_code=401, detail="invalid API key")
    return Caller(
        team_id=str(row["team_id"]),
        key_id=str(row["id"]),
        tokens_per_minute=row["tokens_per_minute"],
        monthly_token_budget=row["monthly_token_budget"],
    )


async def require_admin(request: Request, x_admin_key: str | None = Header(default=None)) -> None:
    """FastAPI dependency: check the `X-Admin-Key` header against ADMIN_API_KEY."""
    expected = request.app.state.settings.admin_api_key
    if not x_admin_key or not hmac.compare_digest(x_admin_key, expected):
        raise HTTPException(status_code=401, detail="invalid admin key")

"""Admin endpoints: create teams, issue API keys, inspect and reset circuit breakers.

Protected by the shared admin key from the environment. There is no list/revoke
endpoint yet; revocation is a matter of setting `api_keys.revoked_at`.
"""

import socket
from typing import Any

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field

from gateway.auth import display_prefix, generate_api_key, hash_api_key, require_admin

router = APIRouter(prefix="/admin", dependencies=[Depends(require_admin)])


class TeamCreate(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    tokens_per_minute: int = Field(gt=0)
    monthly_token_budget: int = Field(gt=0)
    scheduling_weight: int = Field(default=1, gt=0)


class TeamOut(TeamCreate):
    id: str


class KeyCreate(BaseModel):
    team_id: str


class KeyOut(BaseModel):
    id: str
    team_id: str
    key: str  # shown exactly once
    key_prefix: str


@router.post("/teams", status_code=201)
async def create_team(body: TeamCreate, request: Request) -> TeamOut:
    try:
        row = await request.app.state.db.fetchrow(
            """
            INSERT INTO teams (name, tokens_per_minute, monthly_token_budget, scheduling_weight)
            VALUES ($1, $2, $3, $4)
            RETURNING id
            """,
            body.name,
            body.tokens_per_minute,
            body.monthly_token_budget,
            body.scheduling_weight,
        )
    except asyncpg.UniqueViolationError:
        raise HTTPException(status_code=409, detail=f"team {body.name!r} already exists") from None
    return TeamOut(id=str(row["id"]), **body.model_dump())


@router.get("/teams")
async def list_teams(request: Request) -> list[TeamOut]:
    rows = await request.app.state.db.fetch(
        """
        SELECT id, name, tokens_per_minute, monthly_token_budget, scheduling_weight
        FROM teams ORDER BY created_at
        """
    )
    return [TeamOut(**{**dict(r), "id": str(r["id"])}) for r in rows]


@router.post("/keys", status_code=201)
async def create_key(body: KeyCreate, request: Request) -> KeyOut:
    db = request.app.state.db
    try:
        exists = await db.fetchval("SELECT 1 FROM teams WHERE id = $1::uuid", body.team_id)
    except asyncpg.DataError:  # not a valid UUID
        exists = None
    if not exists:
        raise HTTPException(status_code=404, detail="team not found")

    key = generate_api_key()
    row = await db.fetchrow(
        """
        INSERT INTO api_keys (team_id, key_hash, key_prefix)
        VALUES ($1::uuid, $2, $3)
        RETURNING id
        """,
        body.team_id,
        hash_api_key(key),
        display_prefix(key),
    )
    return KeyOut(id=str(row["id"]), team_id=body.team_id, key=key, key_prefix=display_prefix(key))


@router.get("/providers")
async def provider_state(request: Request) -> dict[str, Any]:
    """Circuit breaker state as seen by THIS gateway instance."""
    return {"instance": socket.gethostname(), "breakers": request.app.state.breakers.snapshot()}


@router.post("/providers/reset")
async def reset_breakers(request: Request) -> dict[str, Any]:
    """Close every breaker on this instance (used by tests and chaos scripts)."""
    request.app.state.breakers.reset()
    return {"instance": socket.gethostname(), "breakers": request.app.state.breakers.snapshot()}

"""Batch endpoints.

    POST /v1/batches?model=...      body: JSONL, one prompt per line
    GET  /v1/batches/{id}           progress, derived from the chunk table
    GET  /v1/batches/{id}/results   JSONL, one result per input line, in file order

Submitting stores the job and its chunks in Postgres first, then queues one
stream message per chunk. If queueing fails, the job is still safe: the workers'
reaper finds open chunks with no messages and queues them.

A team can only see its own jobs; another team's job id answers 404.
"""

import json
import logging
from collections.abc import AsyncIterator
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import StreamingResponse

from core import batch_store
from gateway.auth import Caller, require_api_key
from gateway.batch_input import BatchInputError, default_model, parse_jsonl

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/v1/batches")

MAX_BODY_BYTES = 20 * 1024 * 1024

STATUS_SQL = """
SELECT j.id, j.model, j.total_items, j.total_chunks, j.created_at,
       count(*) FILTER (WHERE c.status = 'pending') AS pending,
       count(*) FILTER (WHERE c.status = 'leased')  AS leased,
       count(*) FILTER (WHERE c.status = 'done')    AS done,
       count(*) FILTER (WHERE c.status = 'failed')  AS failed,
       max(c.updated_at) AS last_update,
       (SELECT count(*) FROM batch_results r WHERE r.job_id = j.id AND r.status = 'ok')
           AS items_ok,
       (SELECT count(*) FROM batch_results r WHERE r.job_id = j.id AND r.status = 'error')
           AS items_error
FROM batch_jobs j JOIN batch_chunks c ON c.job_id = j.id
WHERE j.id = $1::uuid AND j.team_id = $2::uuid
GROUP BY j.id
"""


async def job_status(request: Request, job_id: str, team_id: str) -> dict[str, Any]:
    try:
        row = await request.app.state.db.fetchrow(STATUS_SQL, job_id, team_id)
    except Exception:  # malformed UUID
        row = None
    if row is None:
        raise HTTPException(status_code=404, detail="batch not found")

    finished = row["done"] + row["failed"]
    if finished == row["total_chunks"]:
        status = "completed"
    elif finished or row["leased"] or row["items_ok"] or row["items_error"]:
        status = "in_progress"
    else:
        status = "queued"
    return {
        "id": str(row["id"]),
        "object": "batch",
        "model": row["model"],
        "status": status,
        "created_at": row["created_at"].isoformat(),
        "completed_at": row["last_update"].isoformat() if status == "completed" else None,
        "items": {
            "total": row["total_items"],
            "ok": row["items_ok"],
            "error": row["items_error"],
            "remaining": row["total_items"] - row["items_ok"] - row["items_error"],
        },
        "chunks": {
            "total": row["total_chunks"],
            "pending": row["pending"],
            "leased": row["leased"],
            "done": row["done"],
            "failed": row["failed"],
        },
    }


@router.post("", status_code=201)
async def create_batch(
    request: Request, model: str | None = None, caller: Caller = Depends(require_api_key)
) -> dict[str, Any]:
    state = request.app.state
    raw = await request.body()
    if len(raw) > MAX_BODY_BYTES:
        raise HTTPException(status_code=413, detail="batch file too large (max 20 MB)")
    job_model = model or default_model(state.models)
    if job_model not in state.models:
        raise HTTPException(status_code=400, detail=f"unknown model {job_model!r}")
    try:
        items = parse_jsonl(raw.decode("utf-8"), state.models, job_model)
    except UnicodeDecodeError:
        raise HTTPException(status_code=400, detail="batch file must be UTF-8") from None
    except BatchInputError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from None

    job_id, n_chunks = await batch_store.create_job(
        state.db, caller.team_id, caller.key_id, job_model, items
    )
    try:
        await state.scheduler.enqueue(caller.team_id, [(job_id, i) for i in range(n_chunks)])
    except Exception as exc:
        logger.warning("job %s saved but not queued (%s); the reaper will queue it", job_id, exc)
    return await job_status(request, job_id, caller.team_id)


@router.get("/{job_id}")
async def get_batch(
    job_id: str, request: Request, caller: Caller = Depends(require_api_key)
) -> dict[str, Any]:
    return await job_status(request, job_id, caller.team_id)


@router.get("/{job_id}/results")
async def get_results(
    job_id: str, request: Request, caller: Caller = Depends(require_api_key)
) -> StreamingResponse:
    await job_status(request, job_id, caller.team_id)  # 404 unless it is this team's job
    rows = await request.app.state.db.fetch(
        """
        SELECT custom_id, status, provider, response, error
        FROM batch_results WHERE job_id = $1::uuid ORDER BY line
        """,
        job_id,
    )

    async def lines() -> AsyncIterator[str]:
        for r in rows:
            response = json.loads(r["response"]) if r["response"] else None
            out = {
                "custom_id": r["custom_id"],
                "status": r["status"],
                "provider": r["provider"],
                "response": response,
                "error": r["error"],
            }
            yield json.dumps(out) + "\n"

    return StreamingResponse(lines(), media_type="application/jsonl")

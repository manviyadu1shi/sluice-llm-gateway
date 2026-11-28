-- Batch jobs. Postgres is the source of truth; Redis Streams only dispatch work.

CREATE TABLE batch_jobs (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    team_id      UUID NOT NULL REFERENCES teams (id),
    key_id       UUID REFERENCES api_keys (id),
    model        TEXT NOT NULL,          -- default model for lines that name none
    total_items  INTEGER NOT NULL,
    total_chunks INTEGER NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per group of up to 20 prompts. A job's progress is derived from these
-- rows, never stored separately, so a restart resumes exactly where it stopped.
--   status: pending -> leased -> done
--                            \-> failed  (dead letter after the last retry)
CREATE TABLE batch_chunks (
    job_id            UUID NOT NULL REFERENCES batch_jobs (id) ON DELETE CASCADE,
    idx               INTEGER NOT NULL,
    status            TEXT NOT NULL DEFAULT 'pending'
                      CHECK (status IN ('pending', 'leased', 'done', 'failed')),
    attempts          INTEGER NOT NULL DEFAULT 0,
    lease_owner       TEXT,
    lease_expires_at  TIMESTAMPTZ,
    items             JSONB NOT NULL,    -- the input lines of this chunk
    result            JSONB,             -- summary: ok / error counts and tokens
    last_error        TEXT,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (job_id, idx)
);

CREATE INDEX batch_chunks_open_idx ON batch_chunks (status) WHERE status IN ('pending', 'leased');

-- One row per input line. The primary key (job_id, custom_id) is the idempotency
-- key: a chunk processed twice (at-least-once delivery) cannot create duplicates.
CREATE TABLE batch_results (
    job_id             UUID NOT NULL REFERENCES batch_jobs (id) ON DELETE CASCADE,
    custom_id          TEXT NOT NULL,
    line               INTEGER NOT NULL,  -- position in the uploaded file
    chunk_idx          INTEGER NOT NULL,
    status             TEXT NOT NULL CHECK (status IN ('ok', 'error')),
    provider           TEXT,
    response           JSONB,
    error              TEXT,
    prompt_tokens      INTEGER NOT NULL DEFAULT 0,
    completion_tokens  INTEGER NOT NULL DEFAULT 0,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (job_id, custom_id)
);

-- Teams, API keys and the usage ledger.

CREATE TABLE teams (
    id                    UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name                  TEXT NOT NULL UNIQUE,
    tokens_per_minute     INTEGER NOT NULL CHECK (tokens_per_minute > 0),
    monthly_token_budget  BIGINT NOT NULL CHECK (monthly_token_budget > 0),
    scheduling_weight     INTEGER NOT NULL DEFAULT 1 CHECK (scheduling_weight > 0),
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Only the SHA-256 hash of a key is stored. key_prefix (e.g. "gw_AbCd123") lets a
-- human recognise a key in logs without revealing it.
CREATE TABLE api_keys (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    team_id     UUID NOT NULL REFERENCES teams (id),
    key_hash    TEXT NOT NULL UNIQUE,
    key_prefix  TEXT NOT NULL,
    revoked_at  TIMESTAMPTZ,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per chat request. request_id is UNIQUE so a retried ledger write
-- can never create a duplicate row.
CREATE TABLE usage_events (
    id                 BIGSERIAL PRIMARY KEY,
    team_id            UUID NOT NULL REFERENCES teams (id),
    key_id             UUID REFERENCES api_keys (id),
    request_id         TEXT NOT NULL UNIQUE,
    model              TEXT NOT NULL,
    provider           TEXT,
    status             TEXT NOT NULL,
    cache_hit          BOOLEAN NOT NULL DEFAULT false,
    prompt_tokens      INTEGER NOT NULL DEFAULT 0,
    completion_tokens  INTEGER NOT NULL DEFAULT 0,
    cost_usd           NUMERIC(14, 8) NOT NULL DEFAULT 0,
    latency_ms         INTEGER NOT NULL,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX usage_events_team_created_idx ON usage_events (team_id, created_at);

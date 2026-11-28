# Sluice architecture

This document explains how Sluice's parts fit together and what happens to a
request or a batch job from start to finish. The reasons behind each choice are
in [`DECISIONS.md`](../DECISIONS.md).

## Components

```mermaid
flowchart LR
    subgraph clients["Teams"]
        app["Apps and scripts<br/>(OpenAI-compatible)"]
        browser["Browser"]
    end

    subgraph compose["Docker Compose"]
        gw["Gateway × 2<br/>FastAPI"]
        wk["Batch worker × 2<br/>+ reaper"]
        dash["Dashboard<br/>Streamlit"]
        redis[("Redis 7<br/>quotas · caches · streams<br/>breaker and provider stats")]
        pg[("Postgres 16<br/>teams · keys · ledger<br/>batch jobs, chunks, results")]
        ma["mock-a<br/>cheap, flaky"]
        mb["mock-b<br/>pricier, reliable"]
    end

    ollama["Ollama on the host<br/>llama3.2:3b · nomic-embed-text"]

    app -->|"/v1/chat/completions<br/>/v1/batches"| gw
    browser --> dash
    dash -->|"Playground"| gw
    dash -.->|read| pg
    dash -.->|read| redis
    gw <--> redis
    gw <--> pg
    gw -->|"fallback chain"| ma
    gw --> mb
    gw --> ollama
    wk <-->|"fair pick + ack"| redis
    wk <--> pg
    wk --> ma
    wk --> mb
    wk --> ollama
```

| Component | Code | Role |
|---|---|---|
| Gateway | `gateway/` | The single endpoint. Authenticates teams, checks the caches and quotas, routes to a model, streams, records usage, accepts batch jobs. Two replicas share all state through Redis and Postgres. |
| Shared core | `core/` | Logic both gateway and workers use: router, circuit breaker, quota limiter, caches, ledger, pricing, fair scheduler, batch store, migrations. |
| Batch worker | `worker/` | Picks chunks fairly across teams, runs each line through the same router, writes results; also runs the reaper that recovers abandoned work. |
| Mock providers | `mock_provider/` | Fake OpenAI-compatible models whose latency, errors, 429s, timeouts and outages can be switched at runtime. |
| Ollama | host | A real local model, last in the fallback chain, and the embedding model for the optional semantic cache. |
| Dashboard | `dashboard/` | Read-only view of usage, cost (simulated), provider health and job progress, plus a playground. |
| Postgres | `migrations/` | Durable truth: teams, API key hashes, the usage ledger, batch jobs, chunks and results. |
| Redis | | Fast shared state: token buckets, monthly counters, caches, job streams, scheduler counters, breaker and provider statistics. |

## Life of a chat request

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant G as Gateway
    participant R as Redis
    participant P as Postgres
    participant M as Provider chain

    C->>G: POST /v1/chat/completions (Bearer gw_...)
    G->>P: look up SHA-256 of key → team and limits
    alt temperature 0 and not streamed
        G->>R: exact cache (key includes team id)
        opt SEMANTIC_CACHE=true and exact miss
            G->>G: embed last user message (Ollama)
            G->>R: compare with this team's last 500 entries
        end
        R-->>G: hit → answer now (no quota, $0)
    end
    G->>R: Lua: reserve prompt estimate + max_tokens
    R-->>G: refused → 429 + Retry-After
    G->>M: try mock-a → mock-b → ollama<br/>(retries on 5xx/timeout, skip open breakers)
    M-->>G: answer (or first token, for streams)
    G->>R: Lua: refund unused tokens
    G-->>P: usage_events row (background, retried)
    G-->>C: answer + X-Provider, X-Cache, X-Request-Id
```

What each step guarantees:

1. **Auth.** Only the key's hash is stored; an unknown or revoked key gets 401.
2. **Caches.** The team id is part of the exact-cache key, and each team's semantic entries live in their own Redis list, so teams never see each other's answers. Hits skip the quota and cost nothing.
3. **Quota.** One atomic Lua script per step means two replicas can never both spend the last tokens. The reservation is an upper bound; the unused part comes back after the answer.
4. **Routing.** Timeouts and 5xx are retried with jittered backoff; 429 and connection errors fail over at once; a provider whose breaker is open is skipped instantly. For streams, failover is possible only until the first token reaches the client.
5. **Ledger.** Every call, including cache hits, rejections and failures, becomes one row; the unique request id makes retried writes harmless.

## Life of a batch job

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant G as Gateway
    participant P as Postgres
    participant R as Redis streams
    participant W as Worker
    participant M as Provider chain

    C->>G: POST /v1/batches (JSONL)
    G->>P: insert job + chunks of 20 (one transaction)
    G->>R: one message per chunk on the team's stream
    G-->>C: 201 job id
    loop until the job is done
        W->>R: Lua: pick the waiting team with the lowest<br/>tokens-served ÷ weight, read one message
        W->>P: lease the chunk (conditional UPDATE)
        W->>M: each line through the same router
        W->>P: result + ledger row (one transaction per line), renew lease
        W->>P: mark chunk done (or failed after 4 attempts)
        W->>R: charge team counter, acknowledge message
    end
    C->>G: GET /v1/batches/{id} → progress from chunk counts
    C->>G: GET /v1/batches/{id}/results → JSONL in file order
```

### What happens when things break

| Failure | What recovers it |
|---|---|
| Worker crashes mid-chunk | Its lease expires (20 s); the reaper's `XAUTOCLAIM` finds the unacknowledged message, sees the expired lease in Postgres and requeues the chunk. Lines already answered are skipped. |
| Worker is stopped (SIGTERM) | It releases the lease and requeues the chunk immediately, without counting the attempt. |
| Message delivered twice | The second lease attempt fails (chunk done or leased by a live worker) and the message is acknowledged; result and ledger inserts are idempotent anyway. |
| Redis loses its data | The reaper finds chunks that are open in Postgres for a team with nothing queued or in flight, and queues them again. |
| Every service restarts | Job progress is read from the chunk table, so work resumes where it stopped. |
| A chunk keeps failing | Retried 3 times with backoff, then dead-lettered; its lines get error results, the rest of the job continues. |
| A provider is down | The router falls back and the breaker stops calling it; the same as for real-time traffic. |

## Data model (Postgres)

| Table | Key columns | Notes |
|---|---|---|
| `teams` | `id`, `name`, `tokens_per_minute`, `monthly_token_budget`, `scheduling_weight` | |
| `api_keys` | `id`, `team_id`, `key_hash` (unique), `key_prefix`, `revoked_at` | Plain keys are never stored. |
| `usage_events` | `request_id` (unique), `team_id`, `key_id`, `model`, `provider`, `status`, `cache_hit`, token counts, `cost_usd`, `latency_ms`, `created_at` | One row per call; batch lines use `batch-<job>-<custom_id>`. |
| `batch_jobs` | `id`, `team_id`, `model`, `total_items`, `total_chunks` | No stored status. |
| `batch_chunks` | (`job_id`, `idx`), `status`, `attempts`, `lease_owner`, `lease_expires_at`, `items`, `result`, `last_error` | Status: pending → leased → done or failed. |
| `batch_results` | (`job_id`, `custom_id`), `line`, `status`, `provider`, `response`, `error`, token counts | The primary key is the idempotency key. |

## Redis keys

| Key | Type | Purpose |
|---|---|---|
| `sluice:bucket:<team>` | hash | Token bucket (tokens, last refill time); expires when idle. |
| `sluice:month:<team>:<YYYYMM>` | string | Monthly token counter. |
| `sluice:cache:<sha256>` | string | Exact-cache entry, 1 h TTL. |
| `sluice:semcache:<team>` | list | Semantic-cache entries, newest 500, 1 h TTL. |
| `sluice:batch:stream:<team>` | stream | Chunk messages, consumer group `workers`. |
| `sluice:batch:queued` | hash | Messages waiting per team (what the scheduler sees as backlog). |
| `sluice:batch:vtc` | hash | Fair-share counters: tokens served ÷ weight. |
| `sluice:batch:teams`, `sluice:batch:seq` | set, counter | Teams with streams; global arrival order for FIFO mode. |
| `sluice:breakers:<process>` | string | Breaker snapshot per gateway or worker, 10 s TTL. |
| `sluice:pstats:<provider>:<minute>`, `sluice:plat:<provider>` | hash, list | Attempt outcomes per minute and recent latencies, for the dashboard. |

Redis evicts only keys with a TTL (`volatile-lru`), so streams and counters are never evicted, and an append-only file on a volume keeps them across restarts.

## Configuration

| Where | What |
|---|---|
| `config/models.yaml` | Models, provider URLs, simulated prices per 1,000 tokens, priority, fallback chains. |
| `config/teams.seed.yaml` | The demo teams created by `make seed`. |
| `.env` (from `.env.example`) | Admin key, database credentials, Ollama URL, `LIMITER_FAIL_MODE`, `SCHEDULER_MODE`, `LEASE_SECONDS`, `SEMANTIC_CACHE`, `SEMANTIC_THRESHOLD`. |

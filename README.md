# Sluice

When many teams in a company start using AI models, every team ends up writing its own code to call them, nobody can see who is spending how much, one team's runaway script can exhaust everyone's capacity, and when a model provider has an outage every application breaks at once. **Sluice is a single front door that sits between a company's teams and its AI models.** Teams send requests to one OpenAI-compatible endpoint; Sluice checks who they are, makes sure each team stays within its fair share, answers repeated questions from a cache, sends each request to a working model (switching to a backup when one fails), and records every call so usage and cost can be seen per team. For large offline workloads, teams upload a file of prompts as a batch job, and Sluice works through it in the background, sharing capacity fairly between teams and surviving crashes without losing or duplicating work.

All model traffic in this repository goes to two **mock providers** (fake models you can make slow, flaky or broken on demand) and to a **real local model** through Ollama. Cost figures are **simulated** from made-up prices.

## What it does

- **One endpoint, many models:** OpenAI-compatible `POST /v1/chat/completions` (including streaming), routed through a configurable fallback chain (`config/models.yaml`).
- **Resilience:** timeouts, retries with exponential backoff and jitter, failover on errors and 429s, and a circuit breaker per provider. Streams fail over only before the first token reaches the client.
- **Fair quotas:** a token bucket per team in Redis, updated atomically with Lua so several gateway replicas stay correct. Requests reserve their worst-case token count and are refunded the unused part afterwards; over-quota requests get `429` with `Retry-After`.
- **Caching:** an exact-match cache for deterministic (temperature 0) requests, isolated per team, plus an optional semantic cache for paraphrased questions (off by default; see its [measured false-hit rate](docs/semantic-cache-eval.md)).
- **Usage ledger:** every call (served, cached, rejected or failed) is one row in Postgres with tokens, simulated cost and latency.
- **Batch jobs:** upload JSONL; work is split into chunks, dispatched through Redis Streams, leased by workers, retried, dead-lettered when hopeless, and scheduled fairly across teams. Results are written exactly once even with at-least-once delivery.
- **Dashboard:** usage, simulated cost, cache hit rate, provider health and job progress, refreshing live, plus a playground.
- **Proof:** unit and integration tests, a chaos suite that breaks things on purpose, and a benchmark that writes its own report.

## Architecture

```mermaid
flowchart LR
    team["Team apps<br/>(OpenAI SDK, curl)"] -->|"chat · batches"| gw["Gateway × 2<br/>auth · cache · quota<br/>router · ledger"]
    gw <--> redis[("Redis<br/>quotas · caches<br/>job streams")]
    gw <--> pg[("Postgres<br/>keys · ledger<br/>batch jobs")]
    gw -->|"fallback chain"| models["mock-a → mock-b → Ollama<br/>(llama3.2:3b on the host)"]
    wk["Batch workers × 2<br/>fair scheduler · reaper"] <--> redis
    wk <--> pg
    wk --> models
    dash["Dashboard<br/>Streamlit"] -.->|reads| pg
    dash -.->|reads| redis
```

The gateway and the workers share one core library (`core/`), so batch traffic gets exactly the same fallback, circuit breakers and accounting as real-time traffic. Postgres holds the durable truth (keys, ledger, jobs); Redis holds fast shared state (buckets, caches, job queues). Request and batch lifecycles, the data model and every Redis key are described in [docs/architecture.md](docs/architecture.md).

## Run it

**Prerequisites:** Docker Desktop (about 6 GB of memory is plenty), [uv](https://docs.astral.sh/uv/), and [Ollama](https://ollama.com) running on the host with two models pulled:

```sh
ollama pull llama3.2:3b
ollama pull nomic-embed-text
```

Ollama is only needed for the `ollama` model and the optional semantic cache; everything else runs on the mock providers.

**Start everything with one command:**

```sh
make up
```

This builds one image, starts Postgres, Redis, two gateway replicas (ports 8000 and 8001), two batch workers, both mock providers and the dashboard (http://localhost:8501), applies the database migrations, and waits until everything is healthy. Copying `.env.example` to `.env` is optional; the defaults work. `make down` stops everything and keeps the data.

## Demo walkthrough

Run these from the repository root after `make up`. First create the demo teams and keep two of their API keys:

```sh
make -s seed
HEAVY=$(make -s seed | awk '$1 == "heavy" {print $2}')
TINY=$(make -s seed | awk '$1 == "tiny-quota" {print $2}')
```

**1. Send a chat request.** The response headers say which provider answered and whether the cache was used (`X-Cache: BYPASS` here, because only temperature-0 requests are cacheable):

```sh
curl -s -D - -o /dev/null http://localhost:8000/v1/chat/completions \
  -H "Authorization: Bearer $HEAVY" -H 'Content-Type: application/json' \
  -d '{"model": "mock-a", "messages": [{"role": "user", "content": "Hello!"}]}' \
  | grep -iE '^(HTTP|x-provider|x-cache)'
```

**2. Ask the real local model, streamed:**

```sh
curl -sN http://localhost:8000/v1/chat/completions \
  -H "Authorization: Bearer $HEAVY" -H 'Content-Type: application/json' \
  -d '{"model": "ollama", "stream": true, "max_tokens": 30,
       "messages": [{"role": "user", "content": "Name three rivers."}]}'
```

**3. See the cache.** The same temperature-0 question twice: `X-Cache: MISS`, then `HIT`:

```sh
for i in 1 2; do
  curl -s -D - -o /dev/null http://localhost:8000/v1/chat/completions \
    -H "Authorization: Bearer $HEAVY" -H 'Content-Type: application/json' \
    -d '{"model": "mock-a", "temperature": 0, "messages": [{"role": "user", "content": "What is a token bucket?"}]}' \
    | grep -i '^x-cache'
done
```

**4. Break a provider and watch fallback.** With mock-a down, the request still succeeds, answered by mock-b:

```sh
curl -s -o /dev/null -X POST http://localhost:8101/admin/behavior -H 'Content-Type: application/json' -d '{"down": true}'
curl -s -D - -o /dev/null http://localhost:8000/v1/chat/completions \
  -H "Authorization: Bearer $HEAVY" -H 'Content-Type: application/json' \
  -d '{"model": "mock-a", "messages": [{"role": "user", "content": "Still there?"}]}' \
  | grep -iE '^(HTTP|x-provider)'
curl -s -o /dev/null -X POST http://localhost:8101/admin/behavior -H 'Content-Type: application/json' -d '{}'
```

**5. Hit a quota.** The `tiny-quota` team may use 600 tokens per minute. Slow mock-a down so three 250-token requests overlap: two fit, the third gets `429` with `Retry-After`:

```sh
curl -s -o /dev/null -X POST http://localhost:8101/admin/behavior -H 'Content-Type: application/json' -d '{"latency_ms": 1000}'
for i in 1 2 3; do
  curl -s -D - -o /dev/null http://localhost:8000/v1/chat/completions \
    -H "Authorization: Bearer $TINY" -H 'Content-Type: application/json' \
    -d '{"model": "mock-a", "max_tokens": 250, "messages": [{"role": "user", "content": "Hi"}]}' \
    | grep -iE '^(HTTP|retry-after)' &
done; wait
curl -s -o /dev/null -X POST http://localhost:8101/admin/behavior -H 'Content-Type: application/json' -d '{}'
```

**6. Run a batch job** of 500 prompts and read the results:

```sh
python3 -c 'import json
for i in range(500): print(json.dumps({"custom_id": f"q{i}", "max_tokens": 20,
    "messages": [{"role": "user", "content": f"Question {i}"}]}))' > /tmp/sluice-batch.jsonl
JOB=$(curl -s -X POST http://localhost:8000/v1/batches -H "Authorization: Bearer $HEAVY" \
  --data-binary @/tmp/sluice-batch.jsonl | python3 -c 'import sys, json; print(json.load(sys.stdin)["id"])')
sleep 5
curl -s http://localhost:8000/v1/batches/$JOB -H "Authorization: Bearer $HEAVY"; echo
curl -s http://localhost:8000/v1/batches/$JOB/results -H "Authorization: Bearer $HEAVY" | head -n 2
```

**7. Open the dashboard** at http://localhost:8501. Overview shows the traffic above per team; Providers shows circuit breakers and attempt error rates; Jobs shows the batch; Playground sends a prompt with a key pasted from `make -s seed`.

**8. Prove it holds up:**

```sh
make test     # unit + integration tests (about 2 minutes; some restart containers)
make chaos    # about a minute: kill a worker, kill Redis, take a provider down, return 429s
make bench    # rewrites docs/benchmarks.md from a real run (about 70 seconds)
```

## Benchmarks (mock provider)

These numbers were measured against the **mock provider, not real models**: they show the gateway's own overhead and behaviour, not model speed. MacBook Air (Apple M5, 16 GB), 2 gateway replicas and 2 workers in Docker, load generator on the same laptop, 28 November 2026. Full report and method: [docs/benchmarks.md](docs/benchmarks.md).

| Measure | Result |
|---|---|
| Mixed load, 3 teams, 50 simulated users | 725.6 requests/s; p50 41 ms, p95 75 ms, p99 100 ms |
| Gateway overhead vs calling the mock directly (p50) | +13.4 ms (8.2 ms direct, 21.7 ms through the gateway) |
| Success with mock-a down | 100.0% with fallback, 0.0% without |
| Success with mock-a failing 30% of calls | 100.0% with fallback, 7.7% without |
| Success with mock-a returning 429 on every call | 100.0% with fallback, 0.0% without |
| Small batch job waiting behind a 1,000-prompt job | 0.51 s with fair scheduling, 7.08 s first-come-first-served |

The semantic cache was evaluated separately on 52 labelled prompt pairs: at the 0.95 similarity threshold, 1 of 27 different-question pairs was wrongly served a cached answer (3.7%) and 15 of 25 paraphrases were answered from the cache ([docs/semantic-cache-eval.md](docs/semantic-cache-eval.md)).

## Design decisions and tradeoffs

The full record, including what was rejected and why, is in [DECISIONS.md](DECISIONS.md). The main ones:

- **Postgres is the truth, Redis is fast state.** Batch progress is computed from the chunk table, never stored, so a full restart or even a wiped Redis resumes jobs where they stopped. The cost is two systems to run.
- **Reserve, then reconcile.** A request reserves prompt tokens + `max_tokens` before it runs, so a team can never overspend, and gets the unused part back afterwards. To make that bound real, requests without `max_tokens` are capped at 256 output tokens.
- **Quotas fail open.** If Redis is down, requests still flow (with a warning) instead of the whole gateway going down; quotas are unenforced for that time. `LIMITER_FAIL_MODE=closed` flips the choice.
- **Cache before quota.** A cached answer costs nothing and uses no quota, so a team that has run out of quota can still get cached answers.
- **At-least-once delivery, exactly-once results.** Batch chunks may be processed twice after a crash; unique keys on results and ledger rows (written in one transaction) make that harmless. The cost is an occasional repeated model call.
- **Fair, token-based scheduling.** Workers serve the waiting team that has received the fewest tokens per unit of weight, so a huge job cannot starve a small one, as the benchmark shows.
- **Breakers per process, with a fixed failure count.** Simple and fast, but each replica learns about an outage separately, and without fallback a modest error rate can trip the breaker and turn into a full outage for 20 s (measured above).
- **Semantic cache off by default.** It catches paraphrases, but near-identical questions with a different meaning (Fahrenheit → Celsius vs Celsius → Fahrenheit) can receive a confident wrong answer.

**Cost figures are simulated** throughout (prices in `config/models.yaml` are invented), and **known gaps exist**: they are listed at the end of [DECISIONS.md](DECISIONS.md#known-gaps).

## Project layout

```
gateway/        FastAPI app: routes, auth, request flow, batch API
core/           shared by gateway and workers: router, breaker, limiter, caches,
                ledger, pricing, scheduler, batch store, migrations runner
worker/         batch worker, chunk processor, lease reaper
mock_provider/  controllable fake model provider
dashboard/      Streamlit dashboard
migrations/     numbered SQL files
config/         models.yaml (models, prices, fallback), teams.seed.yaml
tests/          unit/ and integration/
chaos/          scripts that break things on purpose and check the outcome
loadtest/       Locust file, benchmark, fairness and semantic-cache evaluations
docs/           architecture, benchmark results, semantic-cache evaluation
```

## Commands

| Command | What it does |
|---|---|
| `make up` / `make down` | Start (build, migrate, wait for healthy) / stop everything |
| `make seed` | Create the demo teams and print API keys |
| `make test` | Unit and integration tests (needs `make up`) |
| `make chaos` | Chaos suite with automatic pass/fail checks |
| `make bench` | Measure and rewrite `docs/benchmarks.md` |
| `make semantic-eval` | Measure the semantic cache and rewrite `docs/semantic-cache-eval.md` |
| `make lint` | Ruff lint and format check |
| `make logs` / `make ps` | Follow logs / list services |

## Configuration

- `config/models.yaml`: models, provider URLs, simulated prices, priorities and fallback chains.
- `config/teams.seed.yaml`: the demo teams (heavy, light, tiny-quota).
- `.env` (copy from `.env.example`): admin key, database credentials, Ollama URL, `LIMITER_FAIL_MODE`, `SCHEDULER_MODE`, `LEASE_SECONDS`, `SEMANTIC_CACHE`, `SEMANTIC_THRESHOLD`.

Admin endpoints (`POST /admin/teams`, `POST /admin/keys`, `GET /admin/teams`, `GET /admin/providers`) require the `X-Admin-Key` header; the default development key is `dev-admin-key`.

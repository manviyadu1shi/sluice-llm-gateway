# Design decisions

A running record of what was chosen, what was rejected, and why.

## Block 1: Skeleton

**One Docker image for all Python services.**
Gateway and mock providers (and later the worker and dashboard) share one image built with `uv sync --frozen`; each service sets its own `command:`. Rejected: one Dockerfile per service. With shared `core/` code that would mean duplicated build steps and version drift for no benefit.

**Ollama runs on the host, not in Compose.**
Docker Desktop on macOS cannot use the Apple GPU, so a containerised model would run on CPU only. The gateway reaches the host at `http://host.docker.internal:11434/v1` (overridable with `OLLAMA_BASE_URL`) and uses Ollama's OpenAI-compatible API, so it needs no special client code.

**Migrations: plain numbered SQL files plus a 40-line runner.**
The runner records applied files in `schema_migrations` and runs each new file in a transaction. A Postgres advisory lock serialises startup so two gateway replicas cannot migrate at the same time. Rejected: Alembic. It is a heavy dependency for a handful of hand-written SQL files, and the project uses raw asyncpg, not an ORM.

**API keys: `gw_` + 32 random bytes, stored as SHA-256.**
The plain key is returned once. The first 10 characters are kept as `key_prefix` so a human can recognise a key in logs. Rejected: bcrypt or argon2. These keys have about 256 bits of entropy, so slow hashing adds latency to every request without adding security. Slow hashes matter for low-entropy human passwords.

**Admin endpoints use one shared `X-Admin-Key` from the environment,** compared in constant time. Auth providers are out of scope.

**Usage ledger writes are fire-and-forget with retries.**
The response is not delayed by Postgres. Each write is retried 5 times with exponential backoff. `request_id` is UNIQUE and the insert uses `ON CONFLICT DO NOTHING`, so a retry after an ambiguous failure cannot double-count. If every attempt fails, the whole event is logged at ERROR so it can be replayed by hand. Pending writes are drained on shutdown.
Rejected: a synchronous write, which adds latency and turns a database blip into a failed request. Also rejected: a Redis queue or outbox for the ledger, which is more moving parts than this stage needs. The known gap is that a hard crash (`kill -9`) loses in-flight writes, a window of a few milliseconds.

**Request ids are always created by the gateway** (uuid4 hex), never taken from the client. Because the id is the ledger's uniqueness key, a client resending its own id would collide with an earlier row and lose an event.

**Failed requests are recorded too,** with `status = 'error'`, zero tokens and zero cost, so the dashboard can show provider error rates from the same table.

**Streaming: the gateway re-frames SSE events instead of copying raw bytes.**
It reads upstream lines, forwards each `data:` line followed by a blank line, and peeks at the JSON to find usage. That keeps the framing correct even if a provider uses different separators. The gateway always asks the provider for `stream_options.include_usage = true` so the final chunk carries real token counts. As a result, clients receive that extra usage chunk (`choices: []`) even when they did not ask for it. OpenAI clients handle this, and it was judged simpler than filtering it out. If a provider reports no usage, tokens are estimated at about 4 characters per token.

**Upstream errors become HTTP 502 for now.**
Provider 4xx, 5xx, 429 and timeouts all return a 502 `upstream_error`. Block 2 replaces this with retries and fallback through the config chain.

**Timeouts:** connect 2 s. For non-streaming calls, and for streaming calls up to the response headers, the whole request is capped at 30 s with `asyncio.timeout`. While a stream is flowing, httpx's 30 s timeout applies per read rather than to the total, so a slow but steady stream is not cut off. Block 2 revisits this alongside retries.

**`X-Provider`, `X-Cache` and `X-Request-Id` are on every chat response.** `X-Request-Id` is on every response of any kind. `X-Cache` is always `MISS` until the cache exists in Block 2.

**Mock provider "down" returns HTTP 503 rather than refusing connections.** It is simpler to toggle at runtime and still counts as a provider failure. Killing the container with `docker compose stop mock-a` covers the connection-refused case. `POST /admin/behavior` replaces the whole behavior, so posting `{}` resets it to healthy.

**Settings come from a frozen dataclass reading `os.environ`.** Rejected: pydantic-settings, an extra dependency for about eight values.

**Host ports are bound to 127.0.0.1:** gateway 8000, Postgres 5433 (to avoid clashing with a local Postgres), mock-a 8101, mock-b 8102. Each container has a memory limit; the whole stack idles at about 165 MB.

## Block 2: Control

**Request order: cache, then quota, then router.**
A cache hit is answered before the quota check, so it uses no quota and costs $0. The answer is already paid for, and serving it puts no load on any provider. It is still written to the ledger with `cache_hit = true` and `provider = 'cache'`. Rejected: charging quota for hits. That would punish teams for repeating identical requests, which is exactly the traffic the cache is meant to make cheap.

**Fallback chain = the requested model, then that model's own `fallback` list.** For `mock-a` that is `mock-a → mock-b → ollama`. The chain is not followed recursively (mock-b's own list is not consulted) so the order is easy to read off the config. `priority` stays in the config but is not used yet.

**Retry and failover rules** (`core/router.py`):
- Timeouts and 5xx: retry the same provider up to 2 times. The wait is a random value between 0 and min(2 s, 0.1 s × 2^n) ("full jitter"), so many clients retrying at once spread out instead of arriving in waves.
- 429, connection refused, malformed reply: fail over immediately with no retry. A 429 means the provider wants less traffic, and retrying a refused connection a few milliseconds later rarely helps.
- Any other 4xx: returned to the client as is, with no failover. The request itself is bad (for example malformed messages), so every provider would reject it. It also counts as a success for the breaker, because the provider answered.
- Every attempt that ends in a timeout, 5xx, 429 or connection error counts as one breaker failure. A down provider therefore opens its breaker after about 2 requests (3 attempts each).

**Timeouts:** connect 2 s; each attempt is capped at 30 s total with `asyncio.timeout`, covering the full body for normal calls and time-to-first-token for streams. Rejected: a single 30 s deadline across all providers. One hanging provider would use the whole budget and the backups would never get a chance. The cost is that a provider that hangs every time takes up to 3 × 30 s before failover, but only until its breaker opens.

**Circuit breaker:** in process, one per provider per gateway instance, as the spec allows. Two replicas each learn about a dead provider separately, which costs a few extra failed attempts. A half-open probe that never reports back (for example its client disconnected) would wedge the breaker, so a new probe is allowed after another 20 s. The state is visible at `GET /admin/providers` (this instance) and copied every 2 s to Redis key `sluice:breakers:<instance>` with a 10 s TTL, so the dashboard can show all replicas and dead instances drop out on their own. Rejected: a shared breaker in Redis. It would make every request depend on one more Redis call, and the spec does not require it.

**Streaming failover:** the router reads the provider's stream until the first real token (text, a finish reason or usage) before returning, buffering any role-only chunks. Until then the client has received nothing, so failing over is invisible. After the first token the stream is committed to that provider. A later failure ends it with an in-band error event, and the ledger records the tokens actually consumed.

**Quota: Lua token bucket per team, reserve then reconcile.**
- The bucket holds `tokens_per_minute` and refills at `tokens_per_minute / 60` tokens per second.
- The reservation is `estimated prompt tokens + max_tokens`. When a client sends no `max_tokens`, the gateway sets it to 256 (`DEFAULT_MAX_TOKENS`) and forwards it to the provider, so the reservation really is an upper bound. The side effect is that answers without an explicit `max_tokens` are capped at 256 tokens. Rejected: reserving 256 without forwarding it, which would let a long answer silently overspend.
- After the answer, the unused part is refunded. If a provider reports more tokens than reserved (only possible when the prompt estimate was low), the extra is charged and the bucket may go negative, down to at most −capacity, paid back by refill.
- The scripts read time with Redis `TIME`, so clocks on different replicas do not matter.
- A request whose reservation is bigger than the whole bucket can never succeed. It gets 429 with type `request_too_large` and **no** `Retry-After`, because waiting would not help.

**Monthly token budget:** enforced in the same Lua script as the bucket, with a counter `sluice:month:<team>:<YYYYMM>` reserved and reconciled together with the bucket. When exhausted, the gateway answers 429 with `Retry-After` set to the start of next month (UTC). The counter lives in Redis only. If Redis loses its data, the month's count restarts, which is accepted here; the ledger in Postgres is the source of truth for billing.

**Limiter fail mode:** `LIMITER_FAIL_MODE=open` (the default) lets requests through with a logged warning when Redis is unreachable; `closed` returns 503. Open was chosen because a gateway whose only job is to reach models should not become a total outage because its rate limiter's store is down. The cost is that quotas are not enforced during the outage. Teams that must never overspend should run with `closed`. Redis socket timeouts are 0.5 s so an outage is detected quickly.

**Redis connection pool must block, not error.** redis-py's default pool raises "Too many connections" once 100 connections are busy, and the limiter treated that like Redis being down and failed open. The 200-concurrent-request test caught this: 185 requests were admitted against a bucket that fits 85. Both gateway and tests now use `BlockingConnectionPool` (100 connections; a caller waits up to 2 s for a free one) from `core/redis_client.py`.

**Exact-match cache:** only `temperature == 0` and non-streaming requests. The key is a SHA-256 of team id, model name, messages (role, content with surrounding whitespace trimmed, name), temperature, max_tokens, and every other request parameter such as `tools` or `top_p`. The spec lists the first five; the rest were added because two requests that differ only in `tools` must not share an answer. Streams are `X-Cache: BYPASS`. Rejected: caching streams, which would mean reassembling SSE into a completion and replaying it as fake chunks; that is more code than its value at this stage. Cache errors are treated as a miss and never fail the request.

**Headers:** `X-Cache` is `HIT`, `MISS` (cacheable but not found) or `BYPASS` (not cacheable). `X-Provider` is the provider that answered, `cache`, or `none` (rejected or every provider failed). Every response also carries `X-Gateway-Instance` (the container hostname), which is how the tests prove both replicas served traffic.

**Two gateway replicas without a load balancer.** Compose runs `replicas: 2` and publishes the host port range 8000–8001, so each replica gets one port. Rejected: adding nginx in front. It is not in the planned service list, and the limiter test wants to aim at each replica deliberately anyway. Redis is published on 127.0.0.1:6380 for the limiter tests.

**Every call is in the ledger,** including quota rejections (`status = 'rate_limited'`) and cache hits, so the dashboard can show rejection and hit rates from one table.

## Block 3: Batch

**Postgres is the source of truth; Redis Streams only dispatch.** A job is three tables: `batch_jobs`; `batch_chunks` (20 prompts each, with status, attempts, lease and summary); and `batch_results` (one row per input line). Job status is never stored. It is computed from chunk counts on every `GET /v1/batches/{id}`, so it cannot drift from reality and a restart needs no repair step. A stream message carries only `(job_id, chunk index)`.

**Submission writes Postgres first, then Redis.** If the gateway dies between the two, or Redis loses data, the job is still safe. The reaper finds open chunks for a team that has nothing queued and nothing in flight, and queues them again. This was tested by wiping Redis (`FLUSHALL`) mid-job: 16 chunks were redispatched from Postgres and the job finished with 400 of 400 results.

**Leases live in Postgres, not just in the stream.** A worker takes a chunk with one conditional UPDATE that only succeeds if the chunk is pending or its lease has expired, so two workers can never both hold a live lease. The lease lasts 20 s (`LEASE_SECONDS`) and is renewed after every line. A worker that loses its lease stops working on the chunk. Rejected: relying only on the stream's pending list. It knows who received a message, not whether that worker is still alive and making progress.

**At-least-once delivery, exactly-once results.**
- Duplicates are allowed to happen: a redelivered message, a reaper requeue, or two reapers racing.
- They are made harmless by idempotent writes. Results use the primary key `(job_id, custom_id)` with `ON CONFLICT DO NOTHING`, so the first write wins. Ledger rows use the request id `batch-<job>-<custom_id>`, which is unique.
- Lines that already have a result are skipped when a chunk is re-run.
- The cost of a duplicate is an occasional repeated provider call, never a repeated result or bill.

**The reaper runs inside every worker** (every 5 s) instead of as a separate service, so it scales and survives with the workers. It does two jobs:
1. It runs `XAUTOCLAIM` on stream entries idle longer than a lease and asks Postgres about each. Finished chunks are just acknowledged, live leases are left alone, and expired ones are requeued at the back of their team's stream.
2. It runs the Postgres orphan scan described above.

**Each worker process gets a fresh consumer name** (`<hostname>-<random>`). A restarted container would otherwise read its old identity's pending messages as its own. Old consumer names stay listed in the group with nothing pending; cleaning them up is left for later.

**Retries: per chunk, inside the worker's lease.**
- A line whose providers all failed (after the router's own retries and fallback) is transient. The chunk is retried, re-running only the lines without a result, after a full-jitter backoff of up to 1, 2, then 4 s.
- After 4 attempts (the first plus 3 retries) the chunk is dead-lettered: status `failed`, its unfinished lines get `error` results, and the rest of the job continues.
- A provider 4xx is permanent for that line, so it gets an error result at once with no chunk retry.
- A chunk whose holders keep crashing reaches the attempt limit the same way, so a "poison" chunk cannot loop forever.
- A graceful shutdown hands the chunk back and does not count the interrupted attempt.

**Graceful shutdown hands work back.** On SIGTERM, the chunk in progress is released in Postgres and requeued immediately. When only the workers were stopped mid-job, both in-flight chunks were handed back at once and the job finished 6.6 s after the stop, with no 20 s lease wait. If the hand-back itself fails (with `docker compose restart`, Postgres stops at the same moment), the worker logs it and still exits, and the lease path recovers the chunk. A bug where a failed hand-back hid the cancellation and kept the worker looping until Docker force-killed it was found in testing and fixed.

**Fair scheduling: Virtual Token Counter.**
- Each team's counter = tokens served ÷ scheduling weight.
- A worker takes the next chunk from the backlogged team with the lowest counter.
- When an idle team (nothing queued, nothing in flight) submits work, its counter is lifted to the minimum of the backlogged teams, so idleness does not bank credit.
- The choice of team plus the `XREADGROUP` of one message is a single Lua script, so concurrent workers never decide from stale state.

**Counters are charged with tokens actually served, when a chunk finishes.** I first charged an estimate (prompt + `max_tokens` per line) when the chunk was picked, then corrected it at the end, so other workers would see in-flight work. Rejected after measuring. The estimates inflated the counter that a newly arrived team was lifted to; once the corrections landed, the heavy team looked cheaper again and won extra picks. The light team waited 1.2 s instead of about 0.3–0.6 s. The cost of charging only on completion is that with many workers, several can pick the same team in one round before any counter moves. With 2 workers that is negligible.

**Measured fairness, from the mock provider at 50 ms per prompt** (`loadtest/batch_fairness.py`). A 1000-prompt job (50 chunks) runs; when 4 of its chunks are done, a 20-prompt job (1 chunk) from another team is submitted.
- **fair:** the light job finished 0.55 s after submission, when the heavy job had 6/50 chunks done.
- **fifo (`SCHEDULER_MODE=fifo`, a baseline kept for comparison):** the light job finished 7.09 s after submission, after all 50 heavy chunks.
- The heavy job's total time was about the same either way (7.96 s vs 7.64 s). Fairness reorders the work; it does not slow the system down.

**FIFO across teams uses a global arrival counter, not stream ids.** Stream ids are ordered only within one stream. Two streams can issue ids in the same millisecond with independent sequence numbers, which made a first FIFO version order teams wrongly (caught by a flaky unit test).

**Batch work does not draw from the per-minute token bucket, but does count against the monthly budget.** The bucket protects interactive latency; batch is already paced by the worker count and the fair scheduler. If batch shared the bucket, one big job could lock its own team out of real-time traffic for minutes. The monthly budget is checked before each chunk attempt (exhausted means the chunk is dead-lettered with that reason) and incremented with actual tokens per line, so batch cannot overspend. The check is soft: a team can go over by at most the chunks in flight.

**Within a chunk, 4 lines run in parallel** (`ITEM_CONCURRENCY`). Rejected: one line at a time, which made a 20-line chunk take 20 provider latencies.

**Batch input:** the raw JSONL file is the request body, with `?model=` as the default for lines that name none. Without it, the default is the model with the lowest `priority` number in `config/models.yaml`, which is now that field's first use. The whole file is validated before anything is stored and rejected with the first bad line number. Limits are 10,000 lines and 20 MB. Rejected: multipart upload, which needs an extra dependency and adds nothing for a single file.

**New model `mock-a-direct`:** mock-a with an empty fallback list, for callers who want the cheap model or nothing. It is also what makes dead-lettering testable, since every other chain ends at the working local model.

**Redis settings changed:** the eviction policy went from `allkeys-lru` to `volatile-lru`, and `appendonly yes` was added with a volume. `allkeys-lru` could evict a job stream or the fair-share counters under memory pressure. `volatile-lru` only evicts keys that have a TTL (cache entries, buckets, breaker snapshots). Losing Redis data entirely is still survivable through the orphan scan, but should not happen in normal operation.

**Shared code moved into `core/`:** the migration runner (`core/db.py`, since workers also apply migrations, safely under the same advisory lock), `completion_usage()` (`core/tokens.py`) and the breaker publisher (`core/breaker.py`). Workers publish breaker state as `sluice:breakers:worker-<consumer>`, gateways as `sluice:breakers:gateway-<host>`.

**Fix: a batch result and its ledger row are committed in one transaction.** Originally the worker inserted the result, then wrote the ledger row as a second, separate step. A crash between the two (`docker compose kill` mid-job) left results with no ledger row, and because a re-run skips lines that already have a result, that usage was never recorded: 398 ledger rows for 400 results. Both inserts now share one transaction (`core/batch_store.py:save_result`): a crash keeps both or neither, and "neither" means the line is simply run again. A regression test forces the ledger insert to fail and checks that the result is rolled back too. The monthly-budget counter in Redis is still updated after the commit, so a crash in that gap can undercount it slightly; it is a soft limit, and Postgres remains the billing record.

## Block 4: Proof

**Dashboard: Streamlit, read-only, four pages** (`dashboard/`).
- **Overview:** requests, tokens, simulated cost, cache hit rate, per team, plus requests per minute by outcome.
- **Providers:** breaker state per process, attempt error rate and latency.
- **Jobs:** progress per job and the fair scheduler's counters.
- **Playground:** sends one request through the gateway with a pasted team key.

Live sections are `st.fragment(run_every=...)` (2–5 s), so the data refreshes without re-running the whole page or resetting the Playground form.

Postgres is read with the project's own driver (asyncpg) through `asyncio.run`, opening one short connection per query. Rejected: adding a synchronous Postgres driver just for the dashboard. At a few queries every few seconds, connection setup is negligible.

Cost is labelled **simulated** everywhere, because the prices in `config/models.yaml` are made up.

**The Playground takes a pasted API key.** Keys are stored only as hashes, so the dashboard cannot list them. `make seed` creates the three seed teams (`config/teams.seed.yaml`) and prints fresh keys. `GET /admin/teams` was added so tools can look up team ids by name.

**Provider health comes from per-attempt statistics, not the ledger.** The ledger records only the provider that finally answered, so a provider that failed and was covered by fallback looks perfect there. The router now reports every attempt (provider, outcome, latency) through an `on_attempt` callback. Gateways and workers write it fire-and-forget to Redis:
- a per-minute hash of outcome counts (2 h TTL);
- a list of the latest 500 latencies per provider.

A Redis problem never slows a request. The cost is one pipelined Redis write per attempt.

**Breaker snapshots report `half_open` once the open period has passed,** even before a call arrives. Previously the dashboard showed "open, next probe in 0.0 s", which is technically the stored state but misleading.

**Chart colours follow a fixed status palette:** ok green, rate-limited amber, error red. Each always appears with a text label in the legend, and there is a table view. The Streamlit accent colour was changed from red to blue because red progress bars read as failure.

**Mock provider request counters** (`GET /admin/stats`, `POST /admin/stats/reset`). Chaos scripts and the benchmark can check what actually reached a provider, which is how "429 is not retried" and "the breaker shields a dead provider" are proven rather than assumed.

**Load test (`loadtest/locustfile.py`).** Three user classes, heavy : light : tiny-quota = 3 : 1 : 1. Heavy sends back-to-back; the others pause 0.2–0.5 s. One request in five repeats a temperature-0 prompt. Users alternate between both gateway replicas. The test creates its own teams and keys at start, so it runs against a fresh stack. A tiny-quota 429 is recorded as a success under its own name: refusing that team *is* the correct behaviour.

**Benchmark numbers come only from the run itself** (`make bench`, `loadtest/bench.py` + `measure.py` + `report.py`).
- Locust's final statistics are read from `--json-file`. Rejected: its CSV, which in a test run missed the final seconds (5,177 requests in the CSV vs 5,685 in the final summary).
- Overhead and failure scenarios use a small closed-loop harness that keeps raw per-request timings and computes nearest-rank percentiles, with no bucketing and no interpolation.
- The run itself records machine details (`system_profiler`), Docker resources, the date and the code version (marked when there are uncommitted changes), along with its own duration.
- Every explanatory claim in the report is backed by a measured column. For example, "each failure row finished within the breaker's 20 s open period" is backed by the *Row took* column.

**"Fallback off" means model `mock-a-direct`:** the same provider with an empty fallback chain. Retries and the circuit breaker still apply. This isolates what fallback adds, rather than comparing against a gateway with every protection removed.

**Finding: the circuit breaker's fixed-count threshold is harsh without fallback.** With mock-a failing 30% of calls and no fallback, only about 6% of requests succeeded in the benchmark, not about 70%. Five failures arrive within a fraction of a second at a few hundred requests per second, the breaker opens, and every request fails fast for 20 s. The spec asks for "5 failures within 30 seconds", so it was kept, but a rate-based threshold would behave better at high traffic, for example "at least 50% of at least 20 calls in the window". With fallback on the effect is harmless (100% success), which is why the gateway always configures a fallback chain for production models. Recorded as a known weakness.

**Chaos suite (`chaos/`, `make chaos`).** Each script prints its EXPECTED outcomes, breaks one thing, and records each observation as a PASS/FAIL check. `run_all.py` runs all four even if one fails and exits non-zero if any did.
- Provider down.
- Provider returning 429.
- Redis killed for 5 s (`docker compose kill`, not stop).
- A worker killed with SIGKILL while it holds a chunk. Rejected: a graceful stop, because a SIGKILL exercises the harder path where the worker cannot hand its chunk back and recovery depends on the lease and the reaper.

**Dependencies:** `streamlit` is a runtime dependency (the dashboard runs in the shared image). `locust` is dev-only, because it runs on the host for load tests and is not needed in containers.

**Dashboard testing:** `tests/integration/test_dashboard.py` uses Streamlit's `AppTest` to run each page against the live database and Redis and asserts there are no exceptions and that real data appears. It also sends a request from the Playground. Visual checks were done with real browser screenshots during development; they are not part of the test suite.

## Semantic cache (stretch, behind `SEMANTIC_CACHE`, default off)

**Where it sits:** after the exact cache misses and before the quota check, for the same requests the exact cache accepts (temperature 0, not streamed). A hit returns `X-Cache: SEMANTIC-HIT`, `X-Provider: cache` and `X-Semantic-Similarity`. It is written to the ledger as `provider = 'semantic-cache'`, `cache_hit = true`, cost $0, so semantic hits can be counted separately from exact ones. On a miss, the answer is stored in both caches. Any failure (Ollama down, Redis error) is a plain miss.

**Only the last user message is embedded; everything else must match exactly.** A fingerprint (SHA-256 of model, earlier messages, `max_tokens` and other parameters) has to be identical before similarity is even considered. Rejected: embedding the whole conversation. Two requests asking the same question under different system prompts ("Answer in French" vs "Answer in German") would then look nearly identical and share an answer. The integration test `test_same_question_under_a_different_system_prompt_does_not_match` covers this.

**Per-team isolation is structural, not statistical.** Each team has its own Redis list, `sluice:semcache:<team_id>`, and a lookup only ever reads the caller's list. Another team's entries are never loaded, so no similarity score can leak them. The test sends team A's prompt word for word from team B (similarity 1.0) and B still gets `MISS`. A mutation check, temporarily making all teams share one list, made the unit test fail, so the test really guards the property.

**Storage:** newest first, `LTRIM` to the 500 most recent entries, list expires an hour after the last write (same TTL as the exact cache). Each entry holds the fingerprint, timestamp, a base64 float32 vector and the response. A lookup reads up to 500 entries and computes all similarities with one numpy matrix product. Vectors are normalised when created, so cosine similarity is a dot product. Rejected: a vector database or the RediSearch module. For 500 vectors per team a linear scan is trivial, and neither is in the stack.

**Hit rule: strictly above the threshold** ("hit only above 0.95"). A unit test with a vector at exactly 0.95 first exposed that float32 rounding puts it at 0.94999998, so an inclusive rule would have hinged on float noise. The tests now use 0.951 and 0.949.

**Embedding:** `nomic-embed-text` through Ollama's OpenAI-compatible `/v1/embeddings`, the same base URL as the `ollama` model, with the task prefix `search_query: ` on both prompts. The prefix was chosen by measurement. At threshold 0.95 it gave 15 of 25 paraphrase hits vs 12 of 25 without, with the same false hits (1 of 27) at every threshold from 0.90 up (`docs/semantic-cache-eval.md`). Each cacheable request that misses the exact cache now also waits for one embedding call to the local model.

**Measured false-hit behaviour (`make semantic-eval`, 52 labelled pairs: 25 paraphrases, 27 different questions, mostly near-misses with one fact changed):**
- At 0.95: **1 false hit of 27 (3.7%)** and 15 of 25 paraphrases hit (60%). The live gateway agreed with the offline prediction on all 52 pairs.
- The one false hit is "Convert 100 degrees Fahrenheit to Celsius." vs "Convert 100 degrees Celsius to Fahrenheit." at similarity **0.9942**, higher than all but one paraphrase. No usable threshold removes it. Embeddings capture topic and wording, not the direction of a conversion.
- From 0.90 to 0.99 the false-hit count stays at 1. Below 0.90 it climbs quickly: 4 at 0.89, 10 at 0.85, 17 at 0.80. Above 0.90 the threshold mostly trades away paraphrase hits (96% at 0.90, 60% at 0.95, 8% at 0.99).
- 0.95 was kept, as the spec asks. The measurements suggest 0.90–0.91 would catch far more paraphrases (92–96%) with no more false hits *on this dataset*. That is too small a sample to justify lowering it for real traffic.

**Why it stays off by default:** a false hit returns a confident, wrong answer that looks like a normal response; in the evaluation the client asked to convert Celsius to Fahrenheit and got the Fahrenheit-to-Celsius answer. Even the best threshold cannot rule that out, so a team should turn it on only for traffic where a near-duplicate answer is acceptable (FAQ-style questions), never for calculations or anything with numbers, directions or negations. Ideas not built: require numbers in the two prompts to match exactly, or let teams opt in per request.

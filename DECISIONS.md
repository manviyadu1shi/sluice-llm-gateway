# Design decisions

What Sluice chose, what it rejected, and why. Organised by topic; the last section
lists the known gaps. Numbers quoted here were measured on a MacBook Air (Apple M5,
16 GB) against the mock provider; see `docs/benchmarks.md` and
`docs/semantic-cache-eval.md` for the full, reproducible results.

## 1. Overall shape

**One Docker image for every Python service.** Gateway, worker, mock providers and dashboard share one image built with `uv sync --frozen`; each service picks its entry point with `command:`. Rejected: one Dockerfile per service, which would duplicate build steps for code that is mostly shared (`core/`).

**Code layout follows who uses it.** `core/` holds everything both the gateway and the batch workers need: router, circuit breaker, quota limiter, caches, ledger, pricing, scheduler, batch store, migrations. So batch traffic gets the same fallback, breakers and accounting as real-time traffic without duplicated logic.

**Ollama runs on the host, not in Compose.** Docker Desktop on macOS cannot use the Apple GPU, so a containerised model would be CPU-only. Containers reach the host at `http://host.docker.internal:11434/v1` (`OLLAMA_BASE_URL`), through Ollama's OpenAI-compatible API, so no special client code is needed.

**Two gateway replicas, no load balancer.** Compose runs `replicas: 2` and publishes the host port range 8000–8001, one port per replica. Rejected: nginx in front. It adds a service, and the quota test wants to aim at each replica deliberately. Inside Docker, the dashboard reaches the gateway by its service name, which Docker's DNS resolves to the replicas.

**Migrations are numbered SQL files with a small runner** (`core/db.py`). Applied files are recorded in `schema_migrations`, each new file runs in a transaction, and a Postgres advisory lock serialises startup so several gateways and workers cannot migrate at once. Rejected: Alembic, a heavy dependency for a few hand-written files in a project that uses raw asyncpg rather than an ORM.

**Settings are frozen dataclasses read from the environment.** Rejected: pydantic-settings, an extra dependency for a dozen values.

**Host ports are bound to 127.0.0.1:** gateways 8000/8001, dashboard 8501, Postgres 5433 and Redis 6380 (offset to avoid clashing with local installs), mock-a 8101, mock-b 8102. Every container has a memory limit.

## 2. Teams, keys and admin

**API keys are `gw_` + 32 random bytes, stored only as SHA-256.** The plain key is shown once; the first 10 characters are kept as `key_prefix` for recognising a key in logs. Rejected: bcrypt or argon2. These keys carry about 256 bits of entropy, so slow hashing would add latency to every request without adding security; slow hashes matter for human passwords.

**Admin endpoints use one shared `X-Admin-Key`,** compared in constant time. Identity providers are out of scope. `GET /admin/teams` lets tools look up team ids by name; `make seed` creates the three demo teams from `config/teams.seed.yaml` and prints fresh keys.

## 3. The real-time request path

**Order: cache, then quota, then router.** A cache hit is answered before the quota check, so it uses no quota and costs nothing: the answer is already paid for and no provider is touched. Rejected: charging quota for hits, which would punish exactly the repeated traffic the cache exists to make cheap. A visible consequence: a team that has run out of quota can still receive cached answers.

**Every call is written to the ledger,** including cache hits, quota rejections (`rate_limited`) and failures (`error`, zero tokens, zero cost), so usage, rejection, hit and error rates all come from one table.

**Request ids are always created by the gateway,** never taken from the client. The id is the ledger's uniqueness key, so a client reusing an id would silently drop an event.

**Headers on every chat response:**
- `X-Request-Id`;
- `X-Cache`: `HIT`, `SEMANTIC-HIT`, `MISS` (cacheable, not found) or `BYPASS` (not cacheable);
- `X-Provider`: the provider that answered, `cache`, or `none` (rejected, or every provider failed).

Every response also carries `X-Gateway-Instance`, which is how tests prove both replicas served traffic.

**Upstream errors:** if every provider in the chain fails, the client gets HTTP 502 with the list of attempts. A provider 4xx other than 429 is returned to the client unchanged (see section 4).

## 4. Routing, retries, timeouts and circuit breakers

**Fallback chain = the requested model, then that model's `fallback` list** in `config/models.yaml`; for `mock-a` that is mock-a → mock-b → ollama. The chain is not followed recursively, so the order can be read straight off the config. The `priority` field picks the default model for batch lines that name none.

**Retry and failover rules** (`core/router.py`):
- **Timeout or 5xx:** retry the same provider up to 2 times. Each wait is random between 0 and min(2 s, 0.1 s × 2ⁿ) ("full jitter"), so clients retrying together spread out instead of arriving in waves.
- **429, connection refused, or a malformed reply:** move to the next provider immediately. A 429 is the provider asking for less traffic, and an instant reconnect rarely helps.
- **Any other 4xx:** return it to the client, with no failover. The request itself is bad and every provider would reject it. It also counts as a breaker *success*, because the provider answered.

**Timeouts:** connect 2 s; each attempt is capped at 30 s with `asyncio.timeout`, which covers the whole body for normal calls and the time to first token for streams. Rejected: a single 30 s deadline across the whole chain, which would let one hanging provider use the entire budget so the backups never get a chance. The cost: a provider that hangs every time can take up to 3 × 30 s before failover, until its breaker opens.

**Circuit breaker per provider, in each process.** It opens after 5 failures within 30 s, skips the provider for 20 s, then lets one probe request through: success closes it, failure re-opens it. A probe that never reports back (its client disconnected) would wedge the breaker, so a new probe is allowed after another open period. Each gateway replica and worker learns about a dead provider separately, which costs a few extra failed attempts. Rejected: a breaker shared in Redis, which would add a Redis round trip to every request. Each process copies its breaker state to Redis every 2 s (`sluice:breakers:<process>`, 10 s TTL), so the dashboard sees every process and dead ones disappear by themselves.

**Measured weakness of the fixed-count threshold.** With mock-a failing 30% of calls and *no* fallback, only 6–8% of requests succeeded across benchmark runs, not about 70%. At a few hundred requests per second, 5 failures arrive within a fraction of a second; the breaker opens and every request fails fast for 20 s. With fallback the same breaker is harmless (100% success), which is why every production model should have a fallback chain. A rate-based threshold (for example "at least 50% of at least 20 calls in the window") would behave better; see Known gaps.

**Streaming fails over only before the first token.** The router reads a stream until its first real token (text, a finish reason or usage), buffering role-only chunks. Until then the client has received nothing, so failover is invisible. After that the stream is committed to that provider. A later failure ends it with an in-band `data: {"error": ...}` event, because the 200 status was already sent, and the ledger records the tokens actually used.

**Streams are re-framed, not copied byte for byte.** Each upstream `data:` line is forwarded followed by a blank line, and the gateway peeks at the JSON for token usage. The gateway always asks the provider for `stream_options.include_usage`, so clients receive a final usage chunk (`choices: []`) even when they did not ask; OpenAI clients accept it, and filtering it out was judged not worth the code. Without reported usage, tokens are estimated at about 4 characters per token.

## 5. Quotas

**Token bucket per team in Redis, updated by Lua.**
- The bucket holds `tokens_per_minute` and refills at a sixtieth of that per second.
- Each step (refill, check, subtract) is one Lua script, which Redis runs atomically, so any number of replicas share a bucket without races.
- Scripts read the clock with Redis `TIME`, so clock skew between replicas does not matter.
- Test: 200 concurrent requests across 2 replicas never consumed more than the bucket plus its refill.

**Reserve, then reconcile.** Admission reserves estimated prompt tokens + `max_tokens`; after the answer, the unused part is refunded. If usage exceeds the reservation (only possible when the prompt estimate was low), the extra is charged and the bucket may go negative, at most −capacity, repaid by refill.

**A request without `max_tokens` gets 256** (`DEFAULT_MAX_TOKENS`), and that value is also forwarded to the provider, so the reservation is a true upper bound. Rejected: reserving 256 without forwarding it, which would let a long answer overspend silently. The tradeoff: answers without an explicit `max_tokens` are capped at 256 tokens.

**Over-quota answers:**
- **429 with `Retry-After`,** computed as missing tokens ÷ refill rate.
- **Bigger than the whole bucket:** 429 with type `request_too_large` and *no* `Retry-After`, because waiting would never help.

**Monthly token budget, in the same script.** A counter `sluice:month:<team>:<YYYYMM>` is reserved and reconciled together with the bucket. When it is exhausted, the gateway answers 429 with `Retry-After` set to the start of next month (UTC).

**Fail open by default.** If Redis is unreachable, `LIMITER_FAIL_MODE=open` lets requests through with a logged warning; `closed` returns 503 instead. Open was chosen because a gateway whose job is reaching models should not become a full outage because the limiter's store is down. The cost: quotas are unenforced during the outage. Redis socket timeouts are 0.5 s, so an outage is detected quickly.

**The Redis connection pool blocks instead of erroring.** redis-py's default pool raises "Too many connections" past 100 busy connections, and the limiter treated that exactly like Redis being down, failing open under heavy load. The concurrency test caught it: 185 requests were admitted against a bucket that fit 85. `core/redis_client.py` now uses a blocking pool (100 connections, callers wait up to 2 s). Lesson: a fail-open path needs a test proving it is *not* taken during normal heavy traffic.

## 6. Caching

**Exact-match cache.**
- **What is cached:** only `temperature == 0`, non-streamed requests; streams get `X-Cache: BYPASS`.
- **The key** is a SHA-256 of team id, model, messages (role, trimmed content, name), temperature, `max_tokens`, and every other request parameter (`tools`, `top_p`, …). Without those parameters, two requests that differ only in `tools` would wrongly share an answer.
- **Entries** live for 1 hour.
- **Rejected:** caching streams, which would mean replaying a stored completion as fake chunks.
- **Errors** in the cache are always treated as a miss.

**Semantic cache, off by default (`SEMANTIC_CACHE=true` to enable).** It is consulted only after the exact cache misses, for the same requests. A hit returns `X-Cache: SEMANTIC-HIT` and `X-Semantic-Similarity`, and is recorded as provider `semantic-cache` at zero cost.
- **Only the last user message is embedded;** everything else must match exactly. A fingerprint covers the model, earlier messages, `max_tokens` and other parameters. Rejected: embedding the whole conversation, which would let the same question under different system prompts share an answer.
- **Per-team isolation is structural.** Each team has its own Redis list (`sluice:semcache:<team>`), its 500 most recent entries, expiring an hour after the last write. A lookup reads only the caller's list, so another team's entries are never loaded and no similarity score can leak them. The test sends team A's prompt word for word from team B (similarity 1.0) and B still misses. Breaking isolation on purpose made the test fail, so it really guards the property.
- **The hit rule is "similarity strictly above the threshold" (0.95).** At exactly 0.95, float32 rounding gives 0.94999998, so an inclusive rule would hinge on float noise.
- **Embeddings** come from `nomic-embed-text` through Ollama, with the `search_query: ` task prefix on both prompts. The prefix was chosen by measurement: 15 of 25 paraphrase hits at 0.95, vs 12 without it, with no extra false hits from 0.90 up.
- **Storage is a linear scan:** up to 500 vectors × 768 numbers per lookup, one numpy matrix product. Rejected: a vector database or RediSearch. Neither is in the stack, and 500 vectors do not need an index.
- **Measured** (52 labelled pairs, mostly near-misses with one fact changed):
  - At 0.95, 1 of 27 different-question pairs was a false hit (3.7%) and 15 of 25 paraphrases hit.
  - The false hit is "Convert 100 °F to Celsius" vs "Convert 100 °C to Fahrenheit", at similarity 0.9942. No usable threshold removes it.
  - From 0.90 to 0.99 the false-hit count stays at 1, and the threshold only trades away paraphrase hits.
- **Why it stays off:** a false hit is a confident, wrong answer that looks normal. Enable it only for FAQ-style traffic, never for calculations or questions with numbers, directions or negations.

## 7. Usage ledger and cost

**One `usage_events` row per call,** written by a background task so the client never waits for Postgres. Each write is retried 5 times with exponential backoff. `request_id` is unique and the insert says `ON CONFLICT DO NOTHING`, so a retry after an ambiguous failure cannot double count. If every attempt fails, the full event is logged at ERROR so it can be replayed by hand. Pending writes are drained on shutdown. Rejected: a synchronous write (latency, and a database blip becomes a failed request) and an outbox queue (more moving parts than needed).

**Cost is computed with `Decimal`** from the per-1,000-token prices in `config/models.yaml` and stored as `NUMERIC(14,8)`, so summing thousands of tiny amounts stays exact. **The prices are made up: every cost figure in Sluice is simulated.**

## 8. Batch platform

**Postgres is the source of truth; Redis Streams only dispatch.**
- A job is three tables: `batch_jobs`, `batch_chunks` (20 prompts each, with status, attempts, lease and summary) and `batch_results` (one row per input line).
- Job status is never stored; it is computed from chunk counts on each request, so it cannot drift and a restart needs no repair step.
- A stream message carries only `(job_id, chunk index)`.

**Submission writes Postgres first, then Redis.** If the gateway dies between the two writes, or Redis loses its data, nothing is lost. The reaper finds open chunks for a team with nothing queued and nothing in flight, and queues them again. Wiping Redis mid-job (`FLUSHALL`) was tested: 16 chunks were re-queued from Postgres and the job finished with 400 of 400 results.

**Leases live in Postgres.** A worker takes a chunk with one conditional UPDATE that succeeds only if the chunk is pending or its lease has expired, so two workers can never both hold a live lease (a test races ten). The lease lasts 20 s (`LEASE_SECONDS`) and is renewed after every line; a worker that loses its lease stops. Rejected: relying on the stream's pending list alone, which records who received a message but not whether that worker is still alive.

**At-least-once delivery, exactly-once results.**
- Duplicates can happen: a redelivery, a reaper requeue, or two reapers racing.
- They are harmless because writes are idempotent. Results have the primary key `(job_id, custom_id)` with `ON CONFLICT DO NOTHING`, and ledger rows use the unique id `batch-<job>-<custom_id>`.
- A re-run skips lines that already have results.
- A line's result and its ledger row are committed in **one transaction**. An earlier version wrote them separately, and a crash between the two (found by killing every service mid-job) left 400 results with only 398 ledger rows: the re-run skipped those lines, so their usage was never billed. A regression test now forces the ledger insert to fail and checks the result rolls back too.

**The reaper runs inside every worker,** every 5 s, so it scales and survives with them. It does two things:
1. It runs `XAUTOCLAIM` on messages idle longer than a lease and checks each chunk in Postgres: finished chunks are acknowledged, live leases are left alone, expired ones are requeued.
2. It runs the orphan scan described above.

**Each worker process uses a fresh consumer name** (`<hostname>-<random>`), so a restarted container never mistakes its previous life's pending messages for its own.

**Retries are per chunk, inside the lease.**
- A line whose providers all failed (after the router's own retries and fallback) makes the chunk retry its missing lines, after a full-jitter wait of up to 1, 2, then 4 s.
- After 4 attempts the chunk is dead-lettered (`failed`): its unfinished lines get error results and the rest of the job continues.
- A provider 4xx is permanent for that line.
- A chunk whose workers keep crashing hits the same limit, so a "poison" chunk cannot loop forever.

**Graceful shutdown hands work back.** On SIGTERM the chunk in progress is released and requeued at once, and the interrupted attempt is not counted. Stopping the workers mid-job resumed with no lease wait (the job finished 6.6 s after the stop). If the hand-back fails (for example Postgres is stopping too), the worker logs it and still exits, and lease expiry recovers the chunk. Testing found a bug where a failed hand-back swallowed the cancellation and kept the worker running until Docker force-killed it.

**Fair scheduling: Virtual Token Counter.**
- Each team's counter is tokens served ÷ scheduling weight, and a worker always serves the waiting team with the lowest counter.
- A team that becomes busy after being idle is lifted to the current minimum, so idleness cannot be banked as credit.
- Choosing the team and reading its next message is one Lua script, so concurrent workers never decide from stale counters.
- Measured with 50 ms per prompt, a 20-prompt job arriving behind a running 1,000-prompt job waited 0.35–0.55 s across runs; first-come-first-served (`SCHEDULER_MODE=fifo`, kept as a baseline) made it wait about 7 s, for the whole big job. The big job's total time was about the same either way.

**Counters are charged with tokens actually served, when a chunk finishes.** An earlier version charged an estimate (prompt + `max_tokens`) at pick time so other workers would see in-flight work. Measurement rejected it: a newly arrived team was lifted to an inflated minimum, and once the estimates were corrected the heavy team won extra rounds (the light job waited 1.2 s instead of about 0.4 s). The cost of charging on completion: with many workers, several may pick the same team before its counter moves.

**FIFO mode uses a global arrival counter, not stream ids.** Ids are ordered only within one stream; two streams can mint ids in the same millisecond, which made a first FIFO version order teams wrongly.

**Batch work does not use the per-minute bucket but does count against the monthly budget.** The bucket protects interactive latency; batch is paced by the worker count and the scheduler. Sharing the bucket would let a team's own big job lock its real-time traffic out for minutes. The monthly budget is checked before each chunk attempt and incremented with actual tokens.

**Inside a chunk, 4 lines run in parallel** (`ITEM_CONCURRENCY`). Rejected: one at a time, which costs 20 provider latencies per chunk.

**Batch input is the raw JSONL file as the request body,** with `?model=` as the default for lines that name none (otherwise the model with the lowest `priority`). The whole file is validated first and rejected with the first bad line number; limits are 10,000 lines and 20 MB. Rejected: multipart upload, an extra dependency for one file. `mock-a-direct` (mock-a with no fallback) exists for callers who want the cheap model or nothing, and it makes dead-lettering testable.

## 9. Redis configuration

**`volatile-lru` eviction with append-only persistence.** `allkeys-lru` could evict a job stream or the fair-share counters under memory pressure; `volatile-lru` evicts only keys with a TTL (cache entries, buckets, breaker snapshots). The append-only file on a volume keeps streams across restarts; losing Redis entirely is still survivable because Postgres can rebuild the queue.

## 10. Observability: the dashboard

**Streamlit, read-only, four pages:**
- **Overview:** requests, tokens, simulated cost, cache hit rate per team, plus requests per minute by outcome.
- **Providers:** breaker state per process, attempt error rate and latency.
- **Jobs:** progress per job and the scheduler's counters.
- **Playground:** send one prompt with a pasted team key.

Live sections use `st.fragment(run_every=...)` so only data reloads. Postgres is read with asyncpg through `asyncio.run`, one short connection per query. Rejected: a second, synchronous Postgres driver just for the dashboard.

**The Playground takes a pasted key,** because keys are stored only as hashes and cannot be listed; `make seed` prints keys.

**Provider health comes from per-attempt statistics, not the ledger.** The ledger records only the provider that finally answered, so a provider covered by fallback looks perfect there. The router reports every attempt through an `on_attempt` callback, and gateways and workers write it to Redis without waiting: per-minute outcome counts (2 h TTL) and the latest 500 latencies per provider. A Redis problem never slows a request.

**Status colours always come with labels:** green ok, amber rate-limited, red error, each named in the legend and backed by a table view. The accent colour is blue, because red progress bars read as failure. Breaker snapshots report `half_open` once the open period has passed, rather than a misleading "open, next probe in 0.0 s".

## 11. Testing, chaos and benchmarks

**Tests:** unit tests run without containers where possible. Redis and Postgres logic (Lua scripts, leases, idempotent writes) is tested against the real services, because faking them would test nothing. Integration tests drive the running stack, including crash and restart tests that kill containers, and dashboard tests that render each page with Streamlit's `AppTest`.

**Mock provider:** `POST /admin/behavior` switches latency, error rate, 429 rate, timeouts and "down" at runtime; posting `{}` restores health. "Down" returns 503 rather than refusing connections, which is simpler to toggle and still a failure; `docker compose stop mock-a` covers refused connections. Request counters (`GET /admin/stats`) let chaos scripts prove what reached a provider, for example that a 429 is never retried.

**Chaos suite (`make chaos`):** provider down, provider returning 429, Redis killed for 5 s, and a worker killed (SIGKILL) while holding a chunk. Each script states its expected outcome and checks it. SIGKILL was chosen over a graceful stop because it exercises the harder path, where recovery depends on lease expiry.

**Benchmarks (`make bench`) never contain a hand-typed number.** Locust's final statistics come from `--json-file`; its CSV missed the last seconds of a run (5,177 vs 5,685 requests). Overhead and failure scenarios use a small harness that keeps raw timings and computes nearest-rank percentiles. The run records machine, Docker resources, date and code version itself. Every explanation in the report is backed by a measured column. "Fallback off" means `mock-a-direct`: same provider, retries and breaker still on, no chain.

**Dependencies:** `streamlit` and `numpy` are runtime dependencies (dashboard and semantic cache, in the shared image); `locust` is dev-only.

## Known gaps

- **Ledger crash window:** a hard crash of a gateway (`kill -9`) loses the few milliseconds of usage events still being written. Batch results are not affected; their ledger rows commit with the result.
- **Count-based breaker threshold:** harsh without fallback at high traffic (see section 4); a rate-based threshold with a minimum call count would be better.
- **Per-process breakers:** each replica and worker learns about a dead provider separately.
- **Hanging providers:** a provider that hangs costs up to 3 × 30 s per request until its breaker opens.
- **Monthly counters live in Redis:** losing Redis data resets the month's count, and the batch path updates it just after committing, so a crash can undercount slightly. Postgres remains the billing record.
- **Batch monthly check is soft:** a team can exceed its budget by the chunks already in flight.
- **Default output cap:** requests without `max_tokens` are capped at 256 output tokens.
- **Streams:** responses always include a usage chunk, and streamed requests are never cached.
- **Fail-open quotas:** quotas are not enforced while Redis is down (unless `LIMITER_FAIL_MODE=closed`).
- **Semantic cache false hits:** about 4% on near-miss pairs at 0.95 in a 52-pair evaluation, which is too small to tune for real traffic; off by default.
- **Old worker consumer names** stay listed in the Redis consumer group (with nothing pending) until cleaned up by hand.
- **Lua scripts build key names themselves,** which works on a single Redis but would need hash tags on Redis Cluster.
- **Simulated costs:** prices are invented, so every cost figure is a simulation.
- **Benchmarks are mock-provider and single-laptop numbers:** the load generator shares CPUs with the system under test, and real models add their own latency.
- **Out of scope:** identity providers, Kubernetes, cloud deployment.

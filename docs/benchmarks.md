# Benchmarks

> **All numbers below were measured against the mock provider, not real models.** The mock answers instantly with an echo, so these results describe the gateway and batch system's own speed and behaviour (routing, quotas, caching, fallback, scheduling), not how fast any model is. Real models add their own latency on top.

Produced by `make bench` (`loadtest/bench.py`); every value comes from that run.

## Run

| | |
|---|---|
| Date | 2026-11-28 13:34 UTC |
| Machine | MacBook Air, Apple M5, 16 GB RAM |
| OS | macOS 26.6.2 |
| Containers | Docker 29.8.1, 10 CPUs, 7.7 GB memory for containers |
| Topology | 2 gateway replicas, 2 batch workers, Postgres 16, Redis 7, mock-a, mock-b |
| Code version | `035946f + uncommitted changes` |

The load generator (Locust and the benchmark script) runs on the same laptop as the containers, so they share the same CPUs.

## 1. Mixed load: three teams at once

Locust, 50 simulated users for 30 s, spread over both gateway replicas (heavy : light : tiny-quota = 3 : 1 : 1). Heavy users send back-to-back; light and tiny-quota pause 0.2–0.5 s. One request in five repeats a temperature-0 prompt (cacheable). Model `mock-a`, `max_tokens` 50.

| Requests | Count | Failures | Req/s | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|
| chat [heavy] | 18,543 | 0 | 624.8 | 43 | 85 | 150 |
| chat [tiny-quota] | 207 | 0 | 7.0 | 35 | 110 | 120 |
| chat [light] | 744 | 0 | 25.1 | 48 | 120 | 220 |
| chat [tiny-quota] 429 (quota) | 563 | 0 | 20.1 | 29 | 61 | 130 |
| All requests | 20,057 | 0 | 675.8 | 43 | 86 | 150 |

`429 (quota)` rows are tiny-quota requests refused by its 600 tokens/minute limit. That is the quota working, so Locust counts them as successes. Percentiles come from Locust's response-time buckets (exact below 100 ms, 10 ms steps up to 1 s).

## 2. Gateway overhead

2,000 identical-size requests per path, 10 in flight, after a 100-request warm-up, timed on the client. Straight to mock-a skips the gateway entirely; through the gateway uses one replica. The gateway path adds API-key lookup (Postgres), two Redis Lua calls for the quota, routing, and the asynchronous ledger write. Requests have no temperature, so the cache is bypassed and every request reaches mock-a.

| Path | Req/s | Mean (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Success |
|---|---:|---:|---:|---:|---:|---:|
| Straight to mock-a | 739 | 13.5 | 8.1 | 9.2 | 15.5 | 100.0% |
| Through the gateway | 452 | 22.1 | 21.1 | 26.8 | 43.8 | 100.0% |
| **Overhead** | | **+8.5** | **+13.1** | **+17.6** | **+28.3** | |

p99 is set by the slowest 1% (about 20 of the 2,000 requests per path), on a laptop that is also running the load generator, so a single slow moment moves it. The p99 difference can even come out negative. Read p50 as the stable overhead figure.

## 3. Success rate during injected provider failures

Each row: 300 requests, 10 in flight, alternating between both gateways, after resetting every circuit breaker. **Fallback on** = model `mock-a` (chain mock-a → mock-b → ollama). **Fallback off** = model `mock-a-direct` (same provider, empty chain; retries and the circuit breaker still apply). *Calls reaching mock-a* counts what mock-a actually received, which shows retries and how quickly the circuit breaker stops sending traffic.

| Injected failure | Fallback | Success | p50 (ms) | p95 (ms) | Served by | Calls reaching mock-a | Row took (s) |
|---|---|---:|---:|---:|---|---:|---:|
| No injected failure | on | 100.0% | 19.2 | 39.3 | mock-a 300 | 300 | 0.7 |
| No injected failure | off | 100.0% | 19.9 | 40.2 | mock-a 300 | 300 | 0.7 |
| mock-a down (HTTP 503 on every call) | on | 100.0% | 17.6 | 42.8 | mock-b 300 | 11 | 0.6 |
| mock-a down (HTTP 503 on every call) | off | 0.0% | 14.9 | 39.0 | - | 10 | 0.6 |
| mock-a fails 30% of calls (HTTP 500) | on | 100.0% | 16.1 | 77.0 | mock-a 23, mock-b 277 | 34 | 0.8 |
| mock-a fails 30% of calls (HTTP 500) | off | 6.3% | 15.7 | 47.0 | mock-a 19 | 29 | 0.6 |
| mock-a rate-limits every call (HTTP 429) | on | 100.0% | 19.6 | 44.2 | mock-b 300 | 10 | 0.7 |
| mock-a rate-limits every call (HTTP 429) | off | 0.0% | 16.6 | 91.5 | - | 11 | 1.0 |

How to read this table:

- With **fallback on**, mock-a's circuit breaker opens after 5 failed calls per gateway (within 30 s); after that mock-a is skipped instantly and mock-b answers, which is why so few calls reach mock-a.
- With **fallback off**, the same breaker turns a partial outage into a full one: once it opens, every request fails fast for the 20 s open period. Every row finished inside that period (see *Row took*), so the 30%-error row shows far fewer successes than 70%. The breaker's threshold is a fixed count (5 failures in 30 s), not a failure *rate*, so at high traffic even a modest error rate trips it. With fallback that is harmless; without it, it is costly (see DECISIONS.md).
- 429 is never retried, so each rate-limited request costs one call to mock-a until the breaker opens.

## 4. Batch fairness

A 1000-prompt job (50 chunks) from one team is running; a 20-prompt job (1 chunk) from another team is submitted once the big job has finished a few chunks. Both use mock-b with 50 ms added per prompt; 2 workers. Timings come from chunk completion timestamps in Postgres.

| Scheduler | Small job waited (s) | Big-job chunks done when small job was submitted | …when small job finished | Big job total (s) |
|---|---:|---:|---:|---:|
| fair (Virtual Token Counter) | 0.54 | 4 | 6 | 7.70 |
| fifo (baseline) | 6.96 | 3 | 50 | 7.51 |

## Reproduce

```sh
make up
make bench   # rewrites this file
```

This run took 66 s.

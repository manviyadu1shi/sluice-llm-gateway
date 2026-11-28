# Benchmarks

> **All numbers below were measured against the mock provider, not real models.** The mock answers instantly with an echo, so these results describe the gateway and batch system's own speed and behaviour (routing, quotas, caching, fallback, scheduling), not how fast any model is. Real models add their own latency on top.

Produced by `make bench` (`loadtest/bench.py`); every value comes from that run.

## Run

| | |
|---|---|
| Date | 2026-11-28 14:20 UTC |
| Machine | MacBook Air, Apple M5, 16 GB RAM |
| OS | macOS 26.6.2 |
| Containers | Docker 29.8.1, 10 CPUs, 7.7 GB memory for containers |
| Topology | 2 gateway replicas, 2 batch workers, Postgres 16, Redis 7, mock-a, mock-b |
| Code version | `a7070db + uncommitted changes` |

The load generator (Locust and the benchmark script) runs on the same laptop as the containers, so they share the same CPUs.

## 1. Mixed load: three teams at once

Locust, 50 simulated users for 30 s, spread over both gateway replicas (heavy : light : tiny-quota = 3 : 1 : 1). Heavy users send back-to-back; light and tiny-quota pause 0.2–0.5 s. One request in five repeats a temperature-0 prompt (cacheable). Model `mock-a`, `max_tokens` 50.

| Requests | Count | Failures | Req/s | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|
| chat [heavy] | 19,987 | 0 | 673.9 | 42 | 75 | 100 |
| chat [light] | 749 | 0 | 25.3 | 45 | 83 | 130 |
| chat [tiny-quota] | 210 | 0 | 7.1 | 31 | 98 | 120 |
| chat [tiny-quota] 429 (quota) | 574 | 0 | 20.7 | 28 | 41 | 57 |
| All requests | 21,520 | 0 | 725.6 | 41 | 75 | 100 |

`429 (quota)` rows are tiny-quota requests refused by its 600 tokens/minute limit. That is the quota working, so Locust counts them as successes. Percentiles come from Locust's response-time buckets (exact below 100 ms, 10 ms steps up to 1 s).

## 2. Gateway overhead

2,000 identical-size requests per path, 10 in flight, after a 100-request warm-up, timed on the client. Straight to mock-a skips the gateway entirely; through the gateway uses one replica. The gateway path adds API-key lookup (Postgres), two Redis Lua calls for the quota, routing, and the asynchronous ledger write. Requests have no temperature, so the cache is bypassed and every request reaches mock-a.

| Path | Req/s | Mean (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Success |
|---|---:|---:|---:|---:|---:|---:|
| Straight to mock-a | 611 | 16.3 | 8.2 | 9.9 | 46.6 | 100.0% |
| Through the gateway | 402 | 24.8 | 21.7 | 31.9 | 90.4 | 100.0% |
| **Overhead** | | **+8.5** | **+13.4** | **+22.0** | **+43.8** | |

p99 is set by the slowest 1% (about 20 of the 2,000 requests per path), on a laptop that is also running the load generator, so a single slow moment moves it. The p99 difference can even come out negative. Read p50 as the stable overhead figure.

## 3. Success rate during injected provider failures

Each row: 300 requests, 10 in flight, alternating between both gateways, after resetting every circuit breaker. **Fallback on** = model `mock-a` (chain mock-a → mock-b → ollama). **Fallback off** = model `mock-a-direct` (same provider, empty chain; retries and the circuit breaker still apply). *Calls reaching mock-a* counts what mock-a actually received, which shows retries and how quickly the circuit breaker stops sending traffic.

| Injected failure | Fallback | Success | p50 (ms) | p95 (ms) | Served by | Calls reaching mock-a | Row took (s) |
|---|---|---:|---:|---:|---|---:|---:|
| No injected failure | on | 100.0% | 18.1 | 42.8 | mock-a 300 | 300 | 0.7 |
| No injected failure | off | 100.0% | 18.5 | 38.6 | mock-a 300 | 300 | 0.7 |
| mock-a down (HTTP 503 on every call) | on | 100.0% | 17.9 | 38.5 | mock-b 300 | 10 | 0.6 |
| mock-a down (HTTP 503 on every call) | off | 0.0% | 14.4 | 45.3 | - | 10 | 0.6 |
| mock-a fails 30% of calls (HTTP 500) | on | 100.0% | 18.6 | 38.1 | mock-a 33, mock-b 267 | 43 | 0.6 |
| mock-a fails 30% of calls (HTTP 500) | off | 7.7% | 14.5 | 36.0 | mock-a 23 | 33 | 0.5 |
| mock-a rate-limits every call (HTTP 429) | on | 100.0% | 21.2 | 44.2 | mock-b 300 | 10 | 0.7 |
| mock-a rate-limits every call (HTTP 429) | off | 0.0% | 15.3 | 29.3 | - | 10 | 0.6 |

How to read this table:

- With **fallback on**, mock-a's circuit breaker opens after 5 failed calls per gateway (within 30 s); after that mock-a is skipped instantly and mock-b answers, which is why so few calls reach mock-a.
- With **fallback off**, the same breaker turns a partial outage into a full one: once it opens, every request fails fast for the 20 s open period. Every row finished inside that period (see *Row took*), so the 30%-error row shows far fewer successes than 70%. The breaker's threshold is a fixed count (5 failures in 30 s), not a failure *rate*, so at high traffic even a modest error rate trips it. With fallback that is harmless; without it, it is costly (see DECISIONS.md).
- 429 is never retried, so each rate-limited request costs one call to mock-a until the breaker opens.

## 4. Batch fairness

A 1000-prompt job (50 chunks) from one team is running; a 20-prompt job (1 chunk) from another team is submitted once the big job has finished a few chunks. Both use mock-b with 50 ms added per prompt; 2 workers. Timings come from chunk completion timestamps in Postgres.

| Scheduler | Small job waited (s) | Big-job chunks done when small job was submitted | …when small job finished | Big job total (s) |
|---|---:|---:|---:|---:|
| fair (Virtual Token Counter) | 0.51 | 4 | 6 | 7.83 |
| fifo (baseline) | 7.08 | 3 | 50 | 7.58 |

## Reproduce

```sh
make up
make bench   # rewrites this file
```

This run took 67 s.

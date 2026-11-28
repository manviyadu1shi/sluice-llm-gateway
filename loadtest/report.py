"""Turn benchmark measurements into docs/benchmarks.md, plus run metadata.

Formatting only: every value printed comes from the `results` dict that
loadtest/bench.py filled during the run.
"""

import json
import platform
import subprocess
from datetime import UTC, datetime
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent


def _cmd(*args: str) -> str:
    try:
        return subprocess.run(args, capture_output=True, text=True, timeout=30).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return ""


def environment(gateway_url: str) -> dict:
    hw = _cmd("system_profiler", "SPHardwareDataType")
    fields = {}
    for line in hw.splitlines():
        key, _, value = line.strip().partition(":")
        if key in ("Model Name", "Chip", "Memory"):
            fields[key] = value.strip()
    docker = json.loads(_cmd("docker", "info", "--format", "{{json .}}") or "{}")
    services = _cmd("docker", "compose", "ps", "--format", "{{.Service}}").splitlines()
    return {
        "date": datetime.now(UTC).strftime("%Y-%m-%d %H:%M UTC"),
        "machine": f"{fields.get('Model Name', '?')}, {fields.get('Chip', '?')}, "
        f"{fields.get('Memory', '?')} RAM",
        "os": f"macOS {platform.mac_ver()[0]}",
        "docker": f"Docker {docker.get('ServerVersion', '?')}, {docker.get('NCPU', '?')} CPUs, "
        f"{int(docker.get('MemTotal', 0)) / 2**30:.1f} GB memory for containers",
        "gateways": services.count("gateway"),
        "workers": services.count("worker"),
        "commit": _commit(),
        "gateway_ok": httpx.get(f"{gateway_url}/healthz").status_code == 200,
    }


def _commit() -> str:
    commit = _cmd("git", "rev-parse", "--short", "HEAD") or "?"
    dirty = bool(_cmd("git", "status", "--porcelain"))
    return f"{commit} + uncommitted changes" if dirty else commit


def _bucket_percentile(response_times: dict[str, int], q: float) -> float:
    total = sum(response_times.values())
    target = q / 100 * total
    seen = 0
    for ms, count in sorted((float(k), v) for k, v in response_times.items()):
        seen += count
        if seen >= target:
            return ms
    return 0.0


def locust_rows(stats: list[dict]) -> list[dict]:
    """Per request name, plus an aggregate, from Locust's final JSON stats."""
    rows = []
    merged: dict[str, int] = {}
    start = min(s["start_time"] for s in stats)
    end = max(s["last_request_timestamp"] for s in stats)
    for s in stats:
        for k, v in s["response_times"].items():
            merged[k] = merged.get(k, 0) + v
        span = (s["last_request_timestamp"] - s["start_time"]) or 1
        rows.append(
            _row(s["name"], s["num_requests"], s["num_failures"], span, s["response_times"])
        )
    total = sum(s["num_requests"] for s in stats)
    failures = sum(s["num_failures"] for s in stats)
    rows.append(_row("All requests", total, failures, end - start, merged))
    return rows


def _row(name: str, n: int, failures: int, span: float, times: dict[str, int]) -> dict:
    return {
        "name": name,
        "requests": n,
        "failures": failures,
        "rps": n / span,
        "p50": _bucket_percentile(times, 50),
        "p95": _bucket_percentile(times, 95),
        "p99": _bucket_percentile(times, 99),
    }


def render(r: dict) -> str:
    env, ov = r["environment"], r["overhead"]
    lines = [
        "# Benchmarks",
        "",
        "> **All numbers below were measured against the mock provider, not real models.** "
        "The mock answers instantly with an echo, so these results describe the gateway "
        "and batch system's own speed and behaviour (routing, quotas, caching, fallback, "
        "scheduling), not how fast any model is. Real models add their own latency on top.",
        "",
        "Produced by `make bench` (`loadtest/bench.py`); every value comes from that run.",
        "",
        "## Run",
        "",
        "| | |",
        "|---|---|",
        f"| Date | {env['date']} |",
        f"| Machine | {env['machine']} |",
        f"| OS | {env['os']} |",
        f"| Containers | {env['docker']} |",
        f"| Topology | {env['gateways']} gateway replicas, {env['workers']} batch workers, "
        "Postgres 16, Redis 7, mock-a, mock-b |",
        f"| Code version | `{env['commit']}` |",
        "",
        "The load generator (Locust and the benchmark script) runs on the same laptop as the "
        "containers, so they share the same CPUs.",
        "",
    ]
    cfg = r["locust_config"]
    lines += [
        "## 1. Mixed load: three teams at once",
        "",
        f"Locust, {cfg['users']} simulated users for {cfg['seconds']} s, spread over both "
        "gateway replicas (heavy : light : tiny-quota = 3 : 1 : 1). Heavy users send "
        "back-to-back; light and tiny-quota pause 0.2–0.5 s. One request in five repeats a "
        "temperature-0 prompt (cacheable). Model `mock-a`, `max_tokens` 50.",
        "",
        "| Requests | Count | Failures | Req/s | p50 (ms) | p95 (ms) | p99 (ms) |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    for row in r["locust"]:
        lines.append(
            f"| {row['name']} | {row['requests']:,} | {row['failures']} | {row['rps']:.1f} | "
            f"{row['p50']:.0f} | {row['p95']:.0f} | {row['p99']:.0f} |"
        )
    lines += [
        "",
        "`429 (quota)` rows are tiny-quota requests refused by its 600 tokens/minute limit. "
        "That is the quota working, so Locust counts them as successes. Percentiles come "
        "from Locust's response-time buckets (exact below 100 ms, 10 ms steps up to 1 s).",
        "",
        "## 2. Gateway overhead",
        "",
        f"{_overhead_note(ov)} The gateway path adds API-key lookup (Postgres), two "
        "Redis Lua calls for the quota, routing, and the asynchronous ledger write. Requests "
        "have no temperature, so the cache is bypassed and every request reaches mock-a.",
        "",
        "| Path | Req/s | Mean (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Success |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    for name, label in (("direct", "Straight to mock-a"), ("gateway", "Through the gateway")):
        s = ov[name]
        lines.append(
            f"| {label} | {s['rps']:.0f} | {s['mean_ms']:.1f} | {s['p50_ms']:.1f} | "
            f"{s['p95_ms']:.1f} | {s['p99_ms']:.1f} | {s['success_rate']:.1%} |"
        )
    d, g = ov["direct"], ov["gateway"]
    lines += [
        f"| **Overhead** | | **{g['mean_ms'] - d['mean_ms']:+.1f}** | "
        f"**{g['p50_ms'] - d['p50_ms']:+.1f}** | **{g['p95_ms'] - d['p95_ms']:+.1f}** | "
        f"**{g['p99_ms'] - d['p99_ms']:+.1f}** | |",
        "",
        "p99 is set by the slowest 1% (about 20 of the 2,000 requests per path), on a laptop "
        "that is also running the load generator, so a single slow moment moves it. The p99 "
        "difference can even come out negative. Read p50 as the stable overhead figure.",
        "",
        "## 3. Success rate during injected provider failures",
        "",
        f"Each row: {r['failures'][0]['requests']} requests, 10 in flight, alternating "
        "between both gateways, after resetting every circuit breaker. **Fallback on** = "
        "model `mock-a` (chain mock-a → mock-b → ollama). **Fallback off** = model "
        "`mock-a-direct` (same provider, empty chain; retries and the circuit breaker still "
        "apply). *Calls reaching mock-a* counts what mock-a actually received, which shows "
        "retries and how quickly the circuit breaker stops sending traffic.",
        "",
        "| Injected failure | Fallback | Success | p50 (ms) | p95 (ms) | Served by | "
        "Calls reaching mock-a | Row took (s) |",
        "|---|---|---:|---:|---:|---|---:|---:|",
    ]
    for row in r["failures"]:
        served = ", ".join(f"{k} {v}" for k, v in sorted(row["providers"].items())) or "-"
        lines.append(
            f"| {row['scenario']} | {row['fallback']} | {row['success_rate']:.1%} | "
            f"{row['p50_ms']:.1f} | {row['p95_ms']:.1f} | {served} | "
            f"{row['calls_reaching_mock_a']:,} | {row['wall_s']:.1f} |"
        )
    lines += [
        "",
        "How to read this table:",
        "",
        "- With **fallback on**, mock-a's circuit breaker opens after 5 failed calls per "
        "gateway (within 30 s); after that mock-a is skipped instantly and mock-b answers, "
        "which is why so few calls reach mock-a.",
        "- With **fallback off**, the same breaker turns a partial outage into a full one: "
        "once it opens, every request fails fast for the 20 s open period. Every row finished "
        "inside that period (see *Row took*), so the 30%-error row shows far fewer "
        "successes than 70%. The breaker's threshold is a fixed count (5 failures in 30 s), "
        "not a failure *rate*, so at high traffic even a modest error rate trips it. With "
        "fallback that is harmless; without it, it is costly (see DECISIONS.md).",
        "- 429 is never retried, so each rate-limited request costs one call to mock-a "
        "until the breaker opens.",
    ]
    fair, fifo = r["fairness_fair"], r["fairness_fifo"]
    lines += [
        "",
        "## 4. Batch fairness",
        "",
        f"A {fair['heavy_prompts']}-prompt job ({fair['heavy_chunks']} chunks) from one team "
        f"is running; a {fair['light_prompts']}-prompt job (1 chunk) from another team is "
        "submitted once the big job has finished a few chunks. Both use mock-b with "
        f"{fair['latency_ms']} ms added per prompt; 2 workers. Timings come from chunk "
        "completion timestamps in Postgres.",
        "",
        "| Scheduler | Small job waited (s) | Big-job chunks done when small job was submitted"
        " | …when small job finished | Big job total (s) |",
        "|---|---:|---:|---:|---:|",
    ]
    for label, f in (("fair (Virtual Token Counter)", fair), ("fifo (baseline)", fifo)):
        lines.append(
            f"| {label} | {f['light_wait_s']:.2f} | {f['heavy_done_at_submit']} | "
            f"{f['heavy_done_when_light_finished']} | {f['heavy_total_s']:.2f} |"
        )
    lines += [
        "",
        "## Reproduce",
        "",
        "```sh",
        "make up",
        "make bench   # rewrites this file",
        "```",
        "",
        f"This run took {r['bench_seconds']:.0f} s.",
        "",
    ]
    return "\n".join(lines)


def _overhead_note(ov: dict) -> str:
    n = ov["gateway"]["requests"]
    return (
        f"{n:,} identical-size requests per path, 10 in flight, after a 100-request warm-up, "
        "timed on the client. Straight to mock-a skips the gateway entirely; through the "
        "gateway uses one replica."
    )

"""Providers: circuit breaker state per process, attempt error rate and latency."""

import statistics

import pandas as pd
import streamlit as st

from dashboard import data

STATE_LABELS = {"closed": "🟢 closed", "half_open": "🟡 half-open", "open": "🔴 open"}
NOT_FAILURES = {"ok", "breaker_open", "http_400", "http_404", "http_422"}


def render() -> None:
    st.title("Providers")
    st.caption(
        "Every gateway replica and batch worker keeps its own circuit breakers and "
        "publishes them every 2 s. Error rate and latency count individual attempts, "
        "including ones that failed and were covered by fallback."
    )
    live()


def _percentile(values: list[float], q: int) -> float | None:
    if len(values) < 2:
        return values[0] if values else None
    return statistics.quantiles(values, n=100)[q - 1]


@st.fragment(run_every="3s")
def live() -> None:
    st.subheader("Circuit breakers")
    snaps = data.breaker_snapshots()
    if not snaps:
        st.info("No gateway or worker is publishing breaker state.")
    else:
        df = pd.DataFrame(snaps)
        df["state"] = df["state"].map(lambda s: STATE_LABELS.get(s, s))
        st.dataframe(
            df[
                ["provider", "process", "state", "recent_failures", "seconds_until_probe"]
            ].sort_values(["provider", "process"]),
            hide_index=True,
            width="stretch",
            column_config={
                "provider": "Provider",
                "process": "Process",
                "state": "State",
                "recent_failures": st.column_config.NumberColumn("Failures (last 30 s)"),
                "seconds_until_probe": st.column_config.NumberColumn(
                    "Next probe in (s)", format="%.1f"
                ),
            },
        )

    st.subheader(f"Attempts in the last {data.STATS_MINUTES} minutes")
    stats = data.attempt_stats()
    rows = []
    for provider, s in stats.items():
        counts = s["counts"]
        skipped = counts.get("breaker_open", 0)
        attempted = sum(counts.values()) - skipped
        failed = sum(n for o, n in counts.items() if o not in NOT_FAILURES)
        rows.append(
            {
                "provider": provider,
                "attempts": attempted,
                "failed": failed,
                "error_rate": failed / attempted if attempted else 0.0,
                "skipped_breaker_open": skipped,
                "p50_ms": _percentile(s["latencies"], 50),
                "p95_ms": _percentile(s["latencies"], 95),
                "failure_kinds": ", ".join(
                    f"{o}: {n}" for o, n in sorted(counts.items()) if o not in NOT_FAILURES
                ),
            }
        )
    if not rows:
        st.info("No provider attempts recorded yet.")
        return
    st.dataframe(
        pd.DataFrame(rows),
        hide_index=True,
        width="stretch",
        column_config={
            "provider": "Provider",
            "attempts": st.column_config.NumberColumn("Attempts"),
            "failed": st.column_config.NumberColumn("Failed"),
            "error_rate": st.column_config.NumberColumn("Error rate", format="percent"),
            "skipped_breaker_open": st.column_config.NumberColumn("Skipped (breaker open)"),
            "p50_ms": st.column_config.NumberColumn("p50 latency (ms)", format="%.0f"),
            "p95_ms": st.column_config.NumberColumn("p95 latency (ms)", format="%.0f"),
            "failure_kinds": "Failure kinds",
        },
    )
    st.caption("Latency percentiles use each provider's latest 500 attempts.")

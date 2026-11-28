"""Overview: requests, tokens, simulated cost and cache hit rate, per team."""

import pandas as pd
import streamlit as st

from dashboard import data

# Status colours (good / warning / critical), always shown with a text label.
OUTCOME_COLORS = {"ok": "#0aac23", "rate_limited": "#fbb315", "error": "#dc3c3d"}

TEAM_SQL = """
SELECT t.name AS team,
       count(*) FILTER (WHERE u.request_id NOT LIKE 'batch-%') AS realtime_requests,
       count(*) FILTER (WHERE u.request_id LIKE 'batch-%')     AS batch_lines,
       sum(u.prompt_tokens + u.completion_tokens)              AS tokens,
       sum(u.cost_usd)                                         AS simulated_cost_usd,
       count(*) FILTER (WHERE u.cache_hit)                     AS cache_hits,
       count(*) FILTER (WHERE u.status = 'ok' AND u.request_id NOT LIKE 'batch-%')
                                                               AS realtime_ok,
       count(*) FILTER (WHERE u.status = 'rate_limited')       AS rejected_429,
       count(*) FILTER (WHERE u.status = 'error')              AS errors
FROM usage_events u JOIN teams t ON t.id = u.team_id
WHERE u.created_at > now() - $1::interval
GROUP BY t.name
ORDER BY count(*) DESC
"""

PER_MINUTE_SQL = """
SELECT date_trunc('minute', created_at) AS minute, status, count(*) AS n
FROM usage_events
WHERE created_at > now() - interval '60 minutes'
GROUP BY 1, 2 ORDER BY 1
"""


def render() -> None:
    st.title("Overview")
    st.caption(
        "Cost is **simulated**: made-up prices from `config/models.yaml` applied to real "
        "token counts. Cache hit rate = cache hits ÷ successful real-time requests."
    )
    label = st.selectbox(
        "Time range", ["Last 15 minutes", "Last hour", "Last 24 hours", "Last 30 days"], index=1
    )
    live(label)


@st.fragment(run_every="5s")
def live(label: str) -> None:
    rows = data.query(TEAM_SQL, data.window(label))
    if not rows:
        st.info("No traffic in this time range yet. Send a request from the Playground.")
        return
    teams = pd.DataFrame(rows)
    requests = int(teams["realtime_requests"].sum() + teams["batch_lines"].sum())
    ok = int(teams["realtime_ok"].sum())
    hit_rate = teams["cache_hits"].sum() / ok if ok else 0.0

    cols = st.columns(5)
    cols[0].metric("Requests", f"{requests:,}")
    cols[1].metric("Tokens", f"{int(teams['tokens'].sum()):,}")
    cols[2].metric("Simulated cost", f"${float(teams['simulated_cost_usd'].sum()):.4f}")
    cols[3].metric("Cache hit rate", f"{hit_rate:.1%}")
    cols[4].metric("Rejected (429)", f"{int(teams['rejected_429'].sum()):,}")

    teams["cache_hit_rate"] = teams.apply(
        lambda r: r["cache_hits"] / r["realtime_ok"] if r["realtime_ok"] else 0.0, axis=1
    )
    st.subheader("Per team")
    st.dataframe(
        teams[
            [
                "team",
                "realtime_requests",
                "batch_lines",
                "tokens",
                "simulated_cost_usd",
                "cache_hit_rate",
                "rejected_429",
                "errors",
            ]
        ],
        hide_index=True,
        width="stretch",
        column_config={
            "team": "Team",
            "realtime_requests": st.column_config.NumberColumn("Real-time requests"),
            "batch_lines": st.column_config.NumberColumn("Batch lines"),
            "tokens": st.column_config.NumberColumn("Tokens", format="%d"),
            "simulated_cost_usd": st.column_config.NumberColumn(
                "Simulated cost (USD)", format="$%.5f"
            ),
            "cache_hit_rate": st.column_config.NumberColumn("Cache hit rate", format="percent"),
            "rejected_429": st.column_config.NumberColumn("Rejected (429)"),
            "errors": st.column_config.NumberColumn("Errors"),
        },
    )

    st.subheader("Requests per minute by outcome (last 60 minutes, all teams)")
    per_minute = pd.DataFrame(data.query(PER_MINUTE_SQL))
    if per_minute.empty:
        return
    wide = per_minute.pivot_table(index="minute", columns="status", values="n", fill_value=0)
    outcomes = [o for o in OUTCOME_COLORS if o in wide.columns]
    st.bar_chart(
        wide[outcomes],
        color=[OUTCOME_COLORS[o] for o in outcomes],
        x_label="Minute",
        y_label="Requests",
    )
    with st.expander("Table view"):
        st.dataframe(wide[outcomes], width="stretch")

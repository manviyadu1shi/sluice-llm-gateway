"""Jobs: progress of recent batch jobs and the fair scheduler's state."""

import pandas as pd
import streamlit as st

from dashboard import data

JOBS_SQL = """
SELECT j.id::text AS job, t.name AS team, j.model, j.created_at, j.total_items, j.total_chunks,
       count(*) FILTER (WHERE c.status = 'done')   AS done,
       count(*) FILTER (WHERE c.status = 'failed') AS failed,
       count(*) FILTER (WHERE c.status = 'leased') AS running,
       max(c.updated_at) AS last_update,
       (SELECT count(*) FROM batch_results r WHERE r.job_id = j.id AND r.status = 'ok')
           AS items_ok,
       (SELECT count(*) FROM batch_results r WHERE r.job_id = j.id AND r.status = 'error')
           AS items_error
FROM batch_jobs j
JOIN teams t ON t.id = j.team_id
JOIN batch_chunks c ON c.job_id = j.id
GROUP BY j.id, t.name
ORDER BY j.created_at DESC
LIMIT 25
"""


def render() -> None:
    st.title("Jobs")
    st.caption(
        "Progress is read from the chunk table (the source of truth), so it is exact even "
        "after crashes and restarts."
    )
    live()


@st.fragment(run_every="2s")
def live() -> None:
    rows = data.query(JOBS_SQL)
    if not rows:
        st.info("No batch jobs yet. Submit one with POST /v1/batches.")
    else:
        jobs = pd.DataFrame(rows)
        finished = jobs["done"] + jobs["failed"]
        jobs["progress"] = finished / jobs["total_chunks"]
        jobs["status"] = [
            "✅ completed" if f == total else ("⏳ running" if f or r else "🕒 queued")
            for f, r, total in zip(finished, jobs["running"], jobs["total_chunks"], strict=True)
        ]
        jobs["duration_s"] = [
            (last - created).total_seconds() if f == total else None
            for last, created, f, total in zip(
                jobs["last_update"],
                jobs["created_at"],
                finished,
                jobs["total_chunks"],
                strict=True,
            )
        ]
        jobs["job"] = jobs["job"].str[:8]
        st.dataframe(
            jobs[
                [
                    "job",
                    "team",
                    "status",
                    "progress",
                    "total_items",
                    "items_ok",
                    "items_error",
                    "failed",
                    "duration_s",
                    "created_at",
                ]
            ],
            hide_index=True,
            width="stretch",
            column_config={
                "job": "Job",
                "team": "Team",
                "status": "Status",
                "progress": st.column_config.ProgressColumn(
                    "Progress (chunks)", min_value=0.0, max_value=1.0, format="percent"
                ),
                "total_items": st.column_config.NumberColumn("Lines"),
                "items_ok": st.column_config.NumberColumn("OK"),
                "items_error": st.column_config.NumberColumn("Errors"),
                "failed": st.column_config.NumberColumn("Dead-lettered chunks"),
                "duration_s": st.column_config.NumberColumn("Took (s)", format="%.1f"),
                "created_at": st.column_config.DatetimeColumn("Submitted", format="HH:mm:ss"),
            },
        )

    st.subheader("Fair scheduler")
    st.caption(
        "The worker always serves the waiting team with the lowest counter "
        "(tokens served ÷ weight)."
    )
    sched = data.scheduler_state()
    if sched:
        st.dataframe(pd.DataFrame(sched), hide_index=True, width="stretch")
    else:
        st.info("The scheduler has not seen any team yet.")

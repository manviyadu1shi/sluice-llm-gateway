"""Sluice dashboard entry point: `streamlit run dashboard/app.py`.

Four pages: Overview, Providers, Jobs, Playground. Live sections refresh
themselves with `st.fragment(run_every=...)`, so only the data reloads, not the
whole page (and not the Playground form).
"""

import streamlit as st

from dashboard.views import jobs, overview, playground, providers

st.set_page_config(page_title="Sluice", page_icon="🌊", layout="wide")

page = st.navigation(
    [
        st.Page(overview.render, title="Overview", icon="📊", default=True),
        st.Page(providers.render, title="Providers", icon="🔌", url_path="providers"),
        st.Page(jobs.render, title="Jobs", icon="📦", url_path="jobs"),
        st.Page(playground.render, title="Playground", icon="💬", url_path="playground"),
    ]
)
st.sidebar.caption("Sluice · all costs are simulated")
page.run()

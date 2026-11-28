"""Playground: send one chat request through the gateway with a team's API key."""

import os
import time

import httpx
import streamlit as st

from core.models_config import load_models
from dashboard import data

MODELS_CONFIG = os.getenv("MODELS_CONFIG", "config/models.yaml")


def render() -> None:
    st.title("Playground")
    st.caption(
        "Sends a real request through the gateway, so it goes through auth, the cache, "
        "quotas, routing and the ledger like any client. Run `make seed` to print API keys."
    )
    models = list(load_models(MODELS_CONFIG))
    with st.form("chat"):
        key = st.text_input("Team API key", type="password", placeholder="gw_...")
        left, mid, right = st.columns(3)
        model = left.selectbox("Model", models, index=0)
        temperature = mid.number_input(
            "Temperature", 0.0, 2.0, 0.0, 0.1, help="Only temperature 0 is cached."
        )
        max_tokens = right.number_input("Max tokens", 1, 1024, 128)
        prompt = st.text_area("Prompt", "Explain a circuit breaker in one sentence.")
        sent = st.form_submit_button("Send", type="primary")
    if not sent:
        return
    if not key.startswith("gw_"):
        st.error("Enter an API key starting with gw_.")
        return

    body = {
        "model": model,
        "messages": [{"role": "user", "content": prompt}],
        "temperature": temperature,
        "max_tokens": int(max_tokens),
    }
    started = time.monotonic()
    try:
        resp = httpx.post(
            f"{data.GATEWAY_URL}/v1/chat/completions",
            json=body,
            headers={"Authorization": f"Bearer {key}"},
            timeout=90,
        )
    except httpx.HTTPError as exc:
        st.error(f"Could not reach the gateway: {exc}")
        return
    elapsed_ms = (time.monotonic() - started) * 1000

    cols = st.columns(4)
    cols[0].metric("HTTP status", resp.status_code)
    cols[1].metric("Provider", resp.headers.get("X-Provider", "-"))
    cols[2].metric("Cache", resp.headers.get("X-Cache", "-"))
    cols[3].metric("Latency", f"{elapsed_ms:.0f} ms")

    payload = resp.json()
    if resp.status_code == 200:
        st.markdown("**Answer**")
        st.write(payload["choices"][0]["message"]["content"])
        usage = payload.get("usage") or {}
        st.caption(
            f"Tokens: {usage.get('prompt_tokens', '?')} prompt + "
            f"{usage.get('completion_tokens', '?')} completion · "
            f"request id {resp.headers.get('X-Request-Id')}"
        )
    else:
        retry = resp.headers.get("Retry-After")
        st.error(payload.get("error", {}).get("message") or payload.get("detail") or payload)
        if retry:
            st.caption(f"Retry-After: {retry} s")
    with st.expander("Raw response"):
        st.json(payload)

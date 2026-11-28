"""Render docs/semantic-cache-eval.md from the measurements in loadtest/semantic_eval.py.

Formatting only: every number and every named example comes from `results`.
"""


def _pct(x: float) -> str:
    return f"{x:.1%}"


def _md(text: str) -> str:
    return text.replace("|", "\\|")


def render(r: dict) -> str:
    threshold = r["configured"]
    env, pairs, sims, e2e = r["environment"], r["pairs"], r["sims"], r["e2e"]
    n_same = sum(p["label"] == "same" for p in pairs)
    n_diff = len(pairs) - n_same
    at = next(row for row in r["sweep"] if row["threshold"] == threshold)
    lines = [
        "# Semantic cache: false-hit evaluation",
        "",
        "> **Every number here was measured.** Similarities come from the real embedding model "
        "(`nomic-embed-text` in the host Ollama); the end-to-end check used the real gateway "
        "with the mock provider answering. Produced by `make semantic-eval` "
        "(`loadtest/semantic_eval.py`).",
        "",
        "| | |",
        "|---|---|",
        f"| Date | {env['date']} |",
        f"| Machine | {env['machine']} |",
        f"| Code version | `{env['commit']}` |",
        "| Embedding | `nomic-embed-text`, prefix `search_query: ` on both prompts, cosine "
        "similarity |",
        "| Hit rule | similarity strictly **above** the threshold, same team, same fingerprint "
        "(model, earlier messages, max_tokens, other parameters) |",
        f"| Dataset | {len(pairs)} prompt pairs (`loadtest/semantic_pairs.jsonl`): {n_same} "
        f"paraphrases that *should* hit, {n_diff} different questions that must *not* hit, "
        "most of them near-misses with one fact changed |",
        "",
        "A **false hit** is a *different* pair whose similarity is above the threshold: the "
        "second question would receive the first question's answer, which is wrong.",
        "",
        f"## Result at the configured threshold ({threshold})",
        "",
        f"- False hits: **{at['false_hits']} of {n_diff}** different-question pairs "
        f"(false-hit rate **{_pct(at['false_hit_rate'])}**).",
        f"- Paraphrase hits: **{at['paraphrase_hits']} of {n_same}** "
        f"({_pct(at['paraphrase_hit_rate'])}); the rest fall back to calling the model.",
        f"- Of all semantic hits, {_pct(at['wrong_share_of_hits'])} returned a wrong answer.",
    ]
    false_now = [
        (s, p) for p, s in zip(pairs, sims, strict=True)
        if p["label"] == "different" and s > threshold
    ]  # fmt: skip
    for s, p in sorted(false_now, key=lambda t: -t[0]):
        lines.append(
            f"- False hit: “{_md(p['a'])}” → “{_md(p['b'])}” (similarity {s:.4f}, {p['kind']})."
        )

    lines += _e2e_section(pairs, sims, e2e, threshold)
    lines += _sweep_section(r, threshold)
    lines += _change_points(pairs, sims, r["thresholds"])
    lines += _prefix_section(r, threshold)
    lines += _pairs_table(pairs, sims, r["sims_no_prefix"], e2e)
    lines += ["", "## Reproduce", "", "```sh", "make up", "make semantic-eval", "```", ""]
    return "\n".join(lines)


def _e2e_section(
    pairs: list[dict], sims: list[float], e2e: list[dict], threshold: float
) -> list[str]:
    predicted = [s > threshold for s in sims]
    actual = [row["second_cache"] == "SEMANTIC-HIT" for row in e2e]
    agree = sum(p == a for p, a in zip(predicted, actual, strict=True))
    first_miss = sum(row["first_cache"] == "MISS" for row in e2e)
    diffs = [
        abs(float(row["similarity_header"]) - s)
        for row, s in zip(e2e, sims, strict=True)
        if row["similarity_header"]
    ]
    hits_same = sum(a for a, p in zip(actual, pairs, strict=True) if p["label"] == "same")
    hits_diff = sum(a for a, p in zip(actual, pairs, strict=True) if p["label"] == "different")
    lines = [
        "",
        "## End to end through the gateway",
        "",
        "Gateways restarted with `SEMANTIC_CACHE=true`; for each pair a fresh team sent prompt A "
        "then prompt B (temperature 0, model `mock-a`).",
        "",
        f"- Prompt A was `X-Cache: MISS` for {first_miss} of {len(e2e)} pairs.",
        f"- Prompt B was `X-Cache: SEMANTIC-HIT` for {hits_same} of "
        f"{sum(p['label'] == 'same' for p in pairs)} paraphrases and {hits_diff} of "
        f"{sum(p['label'] == 'different' for p in pairs)} different questions.",
        f"- The gateway's decision matched the offline prediction (similarity > {threshold}) "
        f"for {agree} of {len(e2e)} pairs.",
    ]
    if diffs:
        lines.append(
            "- Largest difference between the similarity the gateway reported "
            f"(`X-Semantic-Similarity`) and the offline value: {max(diffs):.4f}."
        )
    for row, p in zip(e2e, pairs, strict=True):
        if p["label"] == "different" and row["second_cache"] == "SEMANTIC-HIT":
            lines.append(
                f"- What a false hit looks like: asked “{_md(p['b'])}”, the client received the "
                f"cached answer to the other question: `{_md(row['second_answer'])}`."
            )
    return lines


def _sweep_section(r: dict, threshold: float) -> list[str]:
    lines = [
        "",
        "## Threshold sweep",
        "",
        "| Threshold | False hits | False-hit rate | Paraphrase hits | Paraphrase hit rate | "
        "Wrong share of all hits |",
        "|---:|---:|---:|---:|---:|---:|",
    ]
    for row in r["sweep"]:
        mark = " (configured)" if row["threshold"] == threshold else ""
        lines.append(
            f"| {row['threshold']:.2f}{mark} | {row['false_hits']} | "
            f"{_pct(row['false_hit_rate'])} | {row['paraphrase_hits']} | "
            f"{_pct(row['paraphrase_hit_rate'])} | {_pct(row['wrong_share_of_hits'])} |"
        )
    return lines


def _change_points(pairs: list[dict], sims: list[float], thresholds: list[float]) -> list[str]:
    low, high = min(thresholds), max(thresholds)
    negatives = sorted(
        ((s, p) for p, s in zip(pairs, sims, strict=True) if p["label"] == "different"),
        key=lambda t: -t[0],
    )
    lines = [
        "",
        "## Where the false-hit rate changes",
        "",
        "A different-question pair stops being a false hit once the threshold reaches its "
        "similarity, so the false-hit count changes exactly at these values (lowest first). "
        f"Pairs below {low:.2f} are not listed.",
        "",
        "| Threshold reaches | False hits above it | Pair that stops hitting |",
        "|---:|---:|---|",
    ]
    remaining = sum(s > low for s, _ in negatives)
    for s, p in reversed([(s, p) for s, p in negatives if s > low]):
        remaining -= 1
        lines.append(f"| {s:.4f} | {remaining} | “{_md(p['a'])}” vs “{_md(p['b'])}” |")
    flat = [f"{s:.4f}" for s, _ in negatives if low <= s <= high]  # values inside the swept range
    lines += [
        "",
        f"Inside the swept range {low:.2f}–{high:.2f} the false-hit count changes at "
        f"{len(flat)} value(s): {', '.join(flat) or 'none'}.",
    ]
    return lines


def _prefix_section(r: dict, threshold: float) -> list[str]:
    lines = [
        "",
        "## Embedding prefix: `search_query: ` vs none",
        "",
        "| Threshold | False hits (prefix) | Paraphrase hits (prefix) | False hits (none) | "
        "Paraphrase hits (none) |",
        "|---:|---:|---:|---:|---:|",
    ]
    for with_p, without in zip(r["sweep"], r["sweep_no_prefix"], strict=True):
        if with_p["threshold"] in (0.85, 0.90, 0.93, threshold, 0.97):
            lines.append(
                f"| {with_p['threshold']:.2f} | {with_p['false_hits']} | "
                f"{with_p['paraphrase_hits']} | {without['false_hits']} | "
                f"{without['paraphrase_hits']} |"
            )
    return lines


def _pairs_table(
    pairs: list[dict], sims: list[float], sims_none: list[float], e2e: list[dict]
) -> list[str]:
    lines = [
        "",
        "## Every pair",
        "",
        "| # | Label | Kind | Similarity | No prefix | Gateway result for B | Prompt A "
        "| Prompt B |",
        "|---:|---|---|---:|---:|---|---|---|",
    ]
    order = sorted(range(len(pairs)), key=lambda i: (pairs[i]["label"], -sims[i]))
    for i in order:
        p = pairs[i]
        lines.append(
            f"| {i + 1} | {p['label']} | {p['kind']} | {sims[i]:.4f} | {sims_none[i]:.4f} | "
            f"{e2e[i]['second_cache']} | {_md(p['a'])} | {_md(p['b'])} |"
        )
    return lines

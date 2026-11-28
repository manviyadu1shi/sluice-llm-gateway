"""The statistics the benchmark report is built from."""

from loadtest.measure import Sample, percentile, summarize
from loadtest.report import locust_rows


def test_nearest_rank_percentile() -> None:
    values = [float(v) for v in range(1, 101)]  # 1..100
    assert percentile(values, 50) == 50
    assert percentile(values, 95) == 95
    assert percentile(values, 99) == 99
    assert percentile([7.0], 99) == 7.0
    assert percentile([3.0, 1.0, 2.0], 50) == 2.0  # input order does not matter


def test_summarize_counts_success_and_providers() -> None:
    samples = [Sample(200, 10.0, "mock-b"), Sample(200, 20.0, "mock-a"), Sample(502, 5.0, None)]
    s = summarize(samples, wall_s=0.5)
    assert s["requests"] == 3 and round(s["success_rate"], 3) == 0.667
    assert s["rps"] == 6.0
    assert s["providers"] == {"mock-a": 1, "mock-b": 1}
    assert s["statuses"] == {200: 2, 502: 1}


def test_locust_rows_aggregate_histograms_and_rates() -> None:
    stats = [
        {"name": "a", "num_requests": 4, "num_failures": 0, "start_time": 100.0,
         "last_request_timestamp": 102.0, "response_times": {"10": 3, "50": 1}},
        {"name": "b", "num_requests": 2, "num_failures": 1, "start_time": 100.0,
         "last_request_timestamp": 104.0, "response_times": {"20": 2}},
    ]  # fmt: skip
    rows = {r["name"]: r for r in locust_rows(stats)}
    assert rows["a"]["rps"] == 2.0 and rows["a"]["p50"] == 10 and rows["a"]["p99"] == 50
    total = rows["All requests"]
    assert (total["requests"], total["failures"]) == (6, 1)
    assert total["rps"] == 1.5  # 6 requests over the 4 s from first start to last request
    assert total["p50"] == 10 and total["p95"] == 50

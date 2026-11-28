"""Cache key rules: team isolation, what is and is not part of the key."""

from core.cache import is_cacheable, make_cache_key

MSGS = [{"role": "user", "content": "What is 2+2?"}]


def key(team: str = "t1", **overrides: object) -> str:
    args: dict = {"model": "mock-a", "messages": MSGS, "temperature": 0, "max_tokens": 50}
    args.update(overrides)
    return make_cache_key(team, **args)


def test_same_request_same_key() -> None:
    assert key() == key()


def test_different_teams_never_share_a_key() -> None:
    assert key("t1") != key("t2")


def test_each_input_changes_the_key() -> None:
    base = key()
    assert key(model="mock-b") != base
    assert key(max_tokens=51) != base
    assert key(messages=[{"role": "user", "content": "What is 3+3?"}]) != base
    assert key(messages=[{"role": "system", "content": "What is 2+2?"}]) != base
    assert key(other_params={"top_p": 0.5}) != base


def test_surrounding_whitespace_is_normalised() -> None:
    assert key(messages=[{"role": "user", "content": "  What is 2+2?\n"}]) == key()


def test_streaming_flags_do_not_change_the_key() -> None:
    assert key(other_params={"stream": True, "stream_options": {"include_usage": True}}) == key()


def test_only_temperature_zero_non_streaming_is_cacheable() -> None:
    assert is_cacheable(0, False)
    assert is_cacheable(0.0, False)
    assert not is_cacheable(None, False)
    assert not is_cacheable(0.7, False)
    assert not is_cacheable(0, True)

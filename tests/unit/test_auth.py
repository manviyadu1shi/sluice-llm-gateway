"""API key format and hashing."""

from gateway.auth import _bearer_token, display_prefix, generate_api_key, hash_api_key


def test_generated_keys_have_prefix_and_are_unique() -> None:
    keys = {generate_api_key() for _ in range(100)}
    assert len(keys) == 100
    assert all(k.startswith("gw_") and len(k) > 40 for k in keys)


def test_hash_is_stable_and_does_not_contain_key() -> None:
    key = generate_api_key()
    assert hash_api_key(key) == hash_api_key(key)
    assert key not in hash_api_key(key)
    assert len(hash_api_key(key)) == 64  # hex SHA-256


def test_display_prefix_is_short() -> None:
    assert display_prefix("gw_abcdefghijkl") == "gw_abcdefg"


def test_bearer_token_parsing() -> None:
    assert _bearer_token("Bearer gw_x") == "gw_x"
    assert _bearer_token("bearer  gw_x ") == "gw_x"
    assert _bearer_token("Basic abc") is None
    assert _bearer_token("Bearer ") is None
    assert _bearer_token(None) is None

"""Model config loading and cost calculation."""

from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import ValidationError

from core.models_config import ModelsFile, load_models
from core.pricing import cost_usd

CONFIG = Path(__file__).resolve().parents[2] / "config" / "models.yaml"


def test_real_config_loads() -> None:
    models = load_models(CONFIG)
    assert {"mock-a", "mock-b", "ollama"} <= set(models)
    assert models["mock-a"].chat_url == "http://mock-a:8000/v1/chat/completions"


def test_env_overrides_base_url(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OLLAMA_BASE_URL", "http://example:1234/v1/")
    models = load_models(CONFIG)
    assert models["ollama"].chat_url == "http://example:1234/v1/chat/completions"


def test_unknown_fallback_is_rejected() -> None:
    bad = {
        "models": [
            {
                "name": "a",
                "provider": "a",
                "base_url": "http://a",
                "upstream_model": "a",
                "input_price_per_1k": 0,
                "output_price_per_1k": 0,
                "fallback": ["nope"],
            }
        ]
    }
    with pytest.raises(ValidationError):
        ModelsFile.model_validate(bad)


def test_cost_uses_input_and_output_prices() -> None:
    model = load_models(CONFIG)["mock-b"]  # 0.0030 in, 0.0060 out per 1k
    assert cost_usd(model, 1000, 0) == Decimal("0.003")
    assert cost_usd(model, 0, 1000) == Decimal("0.006")
    assert cost_usd(model, 10, 5) == Decimal("0.00006000")


def test_free_model_costs_nothing() -> None:
    assert cost_usd(load_models(CONFIG)["ollama"], 500, 500) == 0

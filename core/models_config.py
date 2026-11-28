"""Load config/models.yaml into typed objects.

The YAML file is the single place that says which models exist, where each provider
lives, what it costs, and what to fall back to. Loading it into Pydantic objects means
a typo in the file fails loudly at startup instead of halfway through a request.
"""

import os
from decimal import Decimal
from pathlib import Path

import yaml
from pydantic import BaseModel, Field, model_validator


class ModelConfig(BaseModel):
    name: str
    provider: str
    base_url: str
    upstream_model: str
    input_price_per_1k: Decimal = Field(ge=0)
    output_price_per_1k: Decimal = Field(ge=0)
    priority: int = 1
    fallback: list[str] = Field(default_factory=list)
    base_url_env: str | None = None

    @property
    def chat_url(self) -> str:
        return f"{self.base_url.rstrip('/')}/chat/completions"


class ModelsFile(BaseModel):
    models: list[ModelConfig]

    @model_validator(mode="after")
    def check_references(self) -> "ModelsFile":
        names = [m.name for m in self.models]
        if len(names) != len(set(names)):
            raise ValueError("model names must be unique")
        for model in self.models:
            unknown = [f for f in model.fallback if f not in names]
            if unknown:
                raise ValueError(f"model {model.name!r} falls back to unknown models {unknown}")
        return self


def load_models(path: str | Path) -> dict[str, ModelConfig]:
    """Read the YAML file and return models keyed by client-facing name."""
    raw = yaml.safe_load(Path(path).read_text())
    parsed = ModelsFile.model_validate(raw)
    models: dict[str, ModelConfig] = {}
    for model in parsed.models:
        if model.base_url_env and os.getenv(model.base_url_env):
            model = model.model_copy(update={"base_url": os.environ[model.base_url_env]})
        models[model.name] = model
    return models

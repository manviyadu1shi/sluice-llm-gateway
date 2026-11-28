"""Turn token counts into dollars using the prices in config/models.yaml.

Decimal is used instead of float so tiny per-request costs add up exactly
when the dashboard sums thousands of rows.
"""

from decimal import Decimal

from core.models_config import ModelConfig

THOUSAND = Decimal(1000)
COST_PLACES = Decimal("0.00000001")  # matches NUMERIC(14, 8) in usage_events


def cost_usd(model: ModelConfig, prompt_tokens: int, completion_tokens: int) -> Decimal:
    cost = (
        Decimal(prompt_tokens) * model.input_price_per_1k
        + Decimal(completion_tokens) * model.output_price_per_1k
    ) / THOUSAND
    return cost.quantize(COST_PLACES)

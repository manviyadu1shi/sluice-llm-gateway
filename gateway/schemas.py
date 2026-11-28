"""Request body models for the OpenAI-compatible chat endpoint."""

from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class ChatMessage(BaseModel):
    model_config = ConfigDict(extra="allow")
    role: str
    content: str | list[Any] | None = None


class ChatRequest(BaseModel):
    """Only the fields the gateway uses are typed; anything else passes through."""

    model_config = ConfigDict(extra="allow")
    model: str
    messages: list[ChatMessage] = Field(min_length=1)
    stream: bool = False
    temperature: float | None = None
    max_tokens: int | None = Field(default=None, gt=0)

    def message_dicts(self) -> list[dict[str, Any]]:
        return [m.model_dump(exclude_none=True) for m in self.messages]


def build_upstream_payload(body: ChatRequest) -> dict[str, Any]:
    """The JSON sent to providers. The router fills in each provider's model name."""
    payload = body.model_dump(exclude_none=True)
    if body.stream:
        # Ask the provider to append a final chunk with token usage for the ledger.
        payload["stream_options"] = {**payload.get("stream_options", {}), "include_usage": True}
    return payload

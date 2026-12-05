"""Chat model factory: any LangChain provider, chosen by configuration."""

from __future__ import annotations

from langchain.chat_models import init_chat_model
from langchain_core.language_models import BaseChatModel

from data_engineer_agent.config import Settings

# provider prefix -> pip extra that installs its integration
_PROVIDER_EXTRAS = {
    "anthropic": "anthropic",
    "openai": "openai",
    "google_genai": "google",
    "ollama": "ollama",
}


def build_chat_model(settings: Settings, model: str | None = None) -> BaseChatModel:
    """Create a chat model from a "<provider>:<model>" string (e.g. "cohere:command-a-03-2025")."""
    spec = model or settings.llm_model
    try:
        return init_chat_model(spec, temperature=settings.llm_temperature)
    except ImportError as exc:
        provider = spec.split(":", 1)[0]
        extra = _PROVIDER_EXTRAS.get(provider)
        hint = f" Install it with: uv sync --extra {extra}" if extra else ""
        raise RuntimeError(f"The integration for provider '{provider}' is missing.{hint}") from exc

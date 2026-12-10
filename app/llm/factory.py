"""설정(`llm_provider`)에 따라 LLM Adapter 구현을 고른다."""

from app.core.config import Settings
from app.llm.base import LLMAdapter
from app.llm.fake import FakeLLMAdapter
from app.llm.ollama import OllamaAdapter


def create_llm_adapter(settings: Settings) -> LLMAdapter:
    match settings.llm_provider:
        case "ollama":
            return OllamaAdapter(
                base_url=settings.ollama_base_url,
                model=settings.llm_model,
                timeout_seconds=settings.llm_timeout_seconds,
            )
        case "fake":
            return FakeLLMAdapter()
        case other:
            raise ValueError(f"지원하지 않는 llm_provider: {other}")

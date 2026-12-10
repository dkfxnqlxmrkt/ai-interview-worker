"""설정(`llm_provider`)에 따라 LLM Adapter 구현을 고른다."""

import logging

from app.core.config import Settings
from app.llm.base import LLMAdapter
from app.llm.fake import FakeLLMAdapter
from app.llm.ollama import OllamaAdapter

logger = logging.getLogger(__name__)


def create_llm_adapter(settings: Settings) -> LLMAdapter:
    match settings.llm_provider:
        case "ollama":
            return OllamaAdapter(
                base_url=settings.ollama_base_url,
                model=settings.llm_model,
                follow_up_timeout_seconds=settings.llm_timeout_seconds,
                evaluation_timeout_seconds=settings.llm_evaluation_timeout_seconds,
                keep_alive=settings.llm_keep_alive,
            )
        case "fake":
            return FakeLLMAdapter()
        case other:
            raise ValueError(f"지원하지 않는 llm_provider: {other}")


async def warm_up_llm_adapter(adapter: LLMAdapter) -> None:
    """어댑터가 `warm_up()`을 지원하면 호출한다. (프로토콜 밖 기능, 현재 OllamaAdapter만)

    워밍업 실패는 기동을 막지 않는다. 꼬리질문은 LLM 실패 시 MAIN으로 대체되므로
    WARNING 로그만 남기고 계속한다. 취소(`CancelledError`)만 그대로 전파한다.
    """
    warm_up = getattr(adapter, "warm_up", None)
    if not callable(warm_up):
        return
    try:
        await warm_up()
    except Exception as exc:
        logger.warning("LLM 워밍업 중 예기치 않은 오류", extra={"errorType": type(exc).__name__})

"""설정(`llm_provider`)에 따라 LLM Adapter 구현을 고르고, 우선순위 게이트로 감싼다.

- `create_llm_adapter`는 구현체(OllamaAdapter/FakeLLMAdapter)를 그대로 반환한다.
- `wrap_with_priority`가 `PriorityLLMAdapter`로 감싼다. lifespan은 감싼 인스턴스 하나를
  질문 서비스와 Kafka 런타임에 함께 넘겨야 게이트가 동작한다.
"""

import logging

from psycopg_pool import AsyncConnectionPool

from app.core.config import Settings
from app.db.interview_repository import PgInterviewRepository
from app.llm.base import LLMAdapter
from app.llm.fake import FakeLLMAdapter
from app.llm.ollama import OllamaAdapter
from app.llm.pg_coordination import PgCoordinator, build_gate_conninfo
from app.llm.priority import PriorityLLMAdapter

logger = logging.getLogger(__name__)


def create_llm_adapter(settings: Settings) -> LLMAdapter:
    match settings.llm_provider:
        case "ollama":
            return OllamaAdapter(
                base_url=settings.ollama_base_url,
                model=settings.llm_model,
                follow_up_timeout_seconds=settings.llm_timeout_seconds,
                evaluation_timeout_seconds=settings.llm_evaluation_timeout_seconds,
                report_timeout_seconds=settings.llm_report_timeout_seconds,
                keep_alive=settings.llm_keep_alive,
            )
        case "fake":
            return FakeLLMAdapter()
        case other:
            raise ValueError(f"지원하지 않는 llm_provider: {other}")


def wrap_with_priority(
    adapter: LLMAdapter, settings: Settings, pool: AsyncConnectionPool | None = None
) -> PriorityLLMAdapter:
    """꼬리질문 우선 게이트로 감싼다. (app/llm/priority.py)

    `pool`(면접 DB, 세션 상태 확인용)을 주면 PostgreSQL로 전체 Pod를 조율한다
    (`start()` 호출 필요). 없거나 `llm_provider=fake`면 프로세스 안에서만 조율한다.

    `llm_provider=fake`면 Ollama 경합이 없으므로 delay·quiet·세션 대기·선점 상한을 0으로 둔다.
    (로컬 실행·lifespan 테스트에서 채점·리포트가 불필요하게 늦어지지 않게)
    동시 건수 제한은 그대로 적용한다.
    """
    is_fake = settings.llm_provider == "fake"
    coordinator = None
    if pool is not None and not is_fake:
        coordinator = PgCoordinator(
            build_gate_conninfo(settings),
            PgInterviewRepository(pool),
            concurrency=settings.llm_background_concurrency,
        )
    return PriorityLLMAdapter(
        adapter,
        background_concurrency=settings.llm_background_concurrency,
        background_delay_seconds=0.0 if is_fake else settings.llm_background_delay_seconds,
        background_quiet_seconds=0.0 if is_fake else settings.llm_background_quiet_seconds,
        session_wait_seconds=0.0 if is_fake else settings.llm_background_session_wait_seconds,
        max_preemptions=0 if is_fake else settings.llm_background_max_preemptions,
        follow_up_timeout_seconds=settings.llm_timeout_seconds,
        evaluation_timeout_seconds=settings.llm_evaluation_timeout_seconds,
        report_timeout_seconds=settings.llm_report_timeout_seconds,
        coordinator=coordinator,
    )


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

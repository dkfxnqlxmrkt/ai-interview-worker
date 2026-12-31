"""FastAPI 앱. `uvicorn app.main:app`.

- 로깅은 create_app 시점에 설정한다(uvicorn이 자체 log_config를 먼저 적용하므로).
- lifespan: DB 풀(면접 DB, `WORKER_DB_NAME`이 있으면 Worker DB도) →
  임베딩 모델(로드·워밍업) → 저장소 → LLM Adapter(생성·우선순위 게이트·워밍업)
  → QuestionService. 게이트로 감싼 같은 LLM 인스턴스를 QuestionService와 Kafka 런타임이 공유한다.
  실제 LLM이면 게이트가 PostgreSQL 전용 연결 2개로 다른 Pod와 조율한다(app/llm/pg_coordination.py).
  같은 인스턴스를 세션 게이트(`app.state.session_gate`, Kafka 런타임 `session_gate`)로도 쓴다.
  LLM 워밍업 실패는 기동을 막지 않는다(WARNING 로그). `LLM_PROVIDER=fake`면 워밍업하지 않는다.
  모델은 여기서 한 번만 로드한다. 종료 시 LLM Adapter·풀을 닫는다.
- `KAFKA_CONSUMERS_ENABLED=true`면 마지막에 Kafka 런타임(Producer → Consumer 4개)을 백그라운드로
  띄운다. 기다리지 않으므로 Kafka 장애가 기동·질문 API를 막지 않는다(런타임이 백오프로 재연결).
  종료 시 가장 먼저 정지한다(Consumer 처리 취소·오프셋 미커밋 → Producer 정지).
  그 뒤 LLM·풀을 닫는다.
- 미들웨어 순서(바깥→안): TraceIdMiddleware → UnhandledErrorMiddleware → 라우터.
"""

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager

from fastapi import FastAPI

from app.api.errors import UnhandledErrorMiddleware, register_exception_handlers
from app.api.health import router as health_router
from app.api.questions import router as questions_router
from app.consumers.runtime import build_kafka_runtime
from app.core.config import get_settings
from app.core.logging import configure_logging
from app.core.trace import TraceIdMiddleware
from app.db.pool import create_pool
from app.llm.factory import create_llm_adapter, warm_up_llm_adapter, wrap_with_priority
from app.questions.service import QuestionService
from app.rag.embedder import SentenceTransformerEmbedder
from app.rag.repository import PgKnowledgeRepository

logger = logging.getLogger(__name__)

API_PREFIX = "/ai/v1"
DB_OPEN_TIMEOUT_SECONDS = 10.0
_WARMUP_TEXT = "임베딩 모델 워밍업 문장입니다."

Lifespan = Callable[[FastAPI], AbstractAsyncContextManager[None]]


def _elapsed_ms(started: float) -> int:
    return round((time.perf_counter() - started) * 1000)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    total_started = time.perf_counter()

    async with AsyncExitStack() as stack:
        started = time.perf_counter()
        pool = create_pool(settings)
        stack.push_async_callback(pool.close)
        # 접속에 실패하면 기동을 중단한다(fail fast).
        await pool.open(wait=True, timeout=DB_OPEN_TIMEOUT_SECONDS)
        # 지식 조회는 Worker DB. WORKER_DB_NAME이 없으면 면접 DB 풀을 함께 쓴다
        worker_pool = pool
        if settings.worker_db_name is not None:
            worker_pool = create_pool(settings.for_worker_db())
            stack.push_async_callback(worker_pool.close)
            await worker_pool.open(wait=True, timeout=DB_OPEN_TIMEOUT_SECONDS)
        logger.info("lifespan db pool opened", extra={"elapsedMs": _elapsed_ms(started)})

        started = time.perf_counter()
        embedder = await asyncio.to_thread(
            SentenceTransformerEmbedder, settings.embedding_model_name
        )
        await embedder.embed(_WARMUP_TEXT)
        logger.info(
            "lifespan embedding model loaded",
            extra={"model": settings.embedding_model_name, "elapsedMs": _elapsed_ms(started)},
        )

        repository = PgKnowledgeRepository(worker_pool)

        # 꼬리질문 우선 게이트. 같은 인스턴스를 질문 서비스와 Kafka 런타임에 함께 넘긴다
        # PostgreSQL로 다른 Pod의 게이트와 조율한다(연결은 백그라운드, 실패해도 기동한다)
        llm = wrap_with_priority(create_llm_adapter(settings), settings, pool)
        stack.push_async_callback(llm.aclose)
        await llm.start()
        logger.info("lifespan llm adapter created", extra={"llmProvider": settings.llm_provider})
        await warm_up_llm_adapter(llm)

        app.state.question_service = QuestionService(
            repository,
            embedder,
            llm,
            candidate_limit=settings.rag_candidate_limit,
        )
        # 세션 게이트도 같은 인스턴스. /next 라우터가 응답 기록, Kafka 런타임이 대기·종료 기록
        app.state.session_gate = llm

        if settings.kafka_consumers_enabled:
            kafka_runtime = build_kafka_runtime(settings, pool, repository, llm, session_gate=llm)
            # ExitStack은 역순으로 닫으므로 LLM·풀보다 먼저 정지한다
            stack.push_async_callback(kafka_runtime.stop)
            await kafka_runtime.start()
            logger.info(
                "lifespan kafka runtime started",
                extra={"kafkaBootstrapServers": settings.kafka_bootstrap_servers},
            )
        else:
            logger.info("lifespan kafka consumers disabled")

        logger.info("lifespan startup complete", extra={"elapsedMs": _elapsed_ms(total_started)})

        yield

        logger.info("lifespan shutdown")
    logger.info("lifespan shutdown complete")


def create_app(*, lifespan: Lifespan | None = lifespan) -> FastAPI:
    """테스트는 `create_app(lifespan=None)` 후 `dependency_overrides`로 서비스를 넣는다."""
    configure_logging(get_settings())

    app = FastAPI(title="ai-interview-worker", lifespan=lifespan)
    register_exception_handlers(app)
    # add_middleware는 나중에 넣은 것이 바깥이다. TraceId가 가장 바깥이어야 500 응답에도 붙는다.
    app.add_middleware(UnhandledErrorMiddleware)
    app.add_middleware(TraceIdMiddleware)

    app.include_router(questions_router, prefix=API_PREFIX)
    # /health(liveness, llmProvider), /health/llm(LLM 접속 확인). app/api/health.py
    app.include_router(health_router)

    return app


app = create_app()

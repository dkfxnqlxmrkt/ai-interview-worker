"""FastAPI 앱. `uvicorn app.main:app`.

- 로깅은 create_app 시점에 설정한다(uvicorn이 자체 log_config를 먼저 적용하므로).
- lifespan: DB 풀 → 임베딩 모델(로드·워밍업) → 저장소 → LLM Adapter(생성·워밍업) → QuestionService.
  LLM 워밍업 실패는 기동을 막지 않는다(WARNING 로그). `LLM_PROVIDER=fake`면 워밍업하지 않는다.
  모델은 여기서 한 번만 로드한다. 종료 시 LLM Adapter·풀을 닫는다.
- 미들웨어 순서(바깥→안): TraceIdMiddleware → UnhandledErrorMiddleware → 라우터.
"""

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager

from fastapi import FastAPI

from app.api.errors import UnhandledErrorMiddleware, register_exception_handlers
from app.api.questions import router as questions_router
from app.core.config import get_settings
from app.core.logging import configure_logging
from app.core.trace import TraceIdMiddleware
from app.db.pool import create_pool
from app.llm.factory import create_llm_adapter, warm_up_llm_adapter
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

        repository = PgKnowledgeRepository(pool)

        llm = create_llm_adapter(settings)
        stack.push_async_callback(llm.aclose)
        logger.info("lifespan llm adapter created", extra={"llmProvider": settings.llm_provider})
        await warm_up_llm_adapter(llm)

        app.state.question_service = QuestionService(
            repository,
            embedder,
            llm,
            candidate_limit=settings.rag_candidate_limit,
        )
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

    @app.get("/health", tags=["health"])
    async def health() -> dict[str, str]:
        """liveness. DB·모델 상태는 확인하지 않는다."""
        return {"status": "UP"}

    return app


app = create_app()

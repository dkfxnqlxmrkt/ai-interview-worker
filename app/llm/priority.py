"""LLM 호출 우선순위 게이트. 꼬리질문(동기 API)을 채점·리포트(Kafka, 비동기)보다 먼저 처리한다.

CPU Ollama는 요청을 하나씩 처리하고 처리 중인 요청을 선점할 수 없다. 채점이 먼저 Ollama를
잡으면 바로 뒤에 들어온 꼬리질문이 타임아웃(8s)으로 MAIN 대체된다.
(실측 2026-12-10, qwen2.5:3b CPU: 꼬리질문 단독 7.2s, 채점과 동시이면 8s 초과)

- interactive(`generate_follow_up`): 기다리지 않고 바로 inner를 호출한다. 진행 중 건수와
  마지막 종료 시각만 기록한다.
- background(`evaluate_answer`, `generate_report`): 세마포어(동시 N건) 획득 → delay 대기 →
  interactive가 진행 중이 아니고 마지막 interactive 종료 후 quiet가 지날 때까지 대기 → inner 호출.
  대기는 inner 호출 전이므로 inner의 LLM 타임아웃에 포함되지 않는다.
- 굶주림 방지: 세마포어 획득 후 `background_max_wait_seconds`가 지나면 interactive 상태와
  무관하게 진행한다.
- 상태 변화는 `asyncio.Event` 교체로 알린다(바쁜 폴링 없음). 알림이 동기 함수라 예외·취소
  경로(finally)에서도 await 없이 카운트를 복구할 수 있다.
- 로그에는 작업 이름과 대기 시간만 남긴다. (프롬프트·답변·LLM 원문 금지)
"""

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

from app.llm.base import (
    AnswerEvaluation,
    AnswerEvaluationRequest,
    FollowUpQuestion,
    FollowUpRequest,
    LLMAdapter,
    ReportRequest,
    ReportResult,
)

logger = logging.getLogger(__name__)

# background가 interactive 때문에 밀릴 수 있는 최대 시간(세마포어 획득 시점부터, delay 포함).
# Kafka 메시지 처리 예산(기본 480s) 안에서 채점·리포트가 끝나도록 짧게 둔다.
DEFAULT_BACKGROUND_MAX_WAIT_SECONDS = 60.0

T = TypeVar("T")

Clock = Callable[[], float]
Sleep = Callable[[float], Awaitable[Any]]


class PriorityLLMAdapter:
    """`LLMAdapter`를 감싸 꼬리질문을 우선하는 어댑터. 프로세스에서 하나만 만들어 공유한다."""

    def __init__(
        self,
        inner: LLMAdapter,
        *,
        background_concurrency: int,
        background_delay_seconds: float,
        background_quiet_seconds: float,
        background_max_wait_seconds: float = DEFAULT_BACKGROUND_MAX_WAIT_SECONDS,
        clock: Clock = time.monotonic,
        sleep: Sleep = asyncio.sleep,
    ) -> None:
        if background_concurrency < 1:
            raise ValueError("background_concurrency는 1 이상이어야 한다")
        self._inner = inner
        self._background_delay_seconds = background_delay_seconds
        self._background_quiet_seconds = background_quiet_seconds
        self._background_max_wait_seconds = background_max_wait_seconds
        self._clock = clock
        self._sleep = sleep
        self._background_semaphore = asyncio.Semaphore(background_concurrency)
        self._interactive_in_flight = 0
        self._last_interactive_finished: float | None = None
        self._changed = asyncio.Event()
        # 프로토콜 밖 기능(OllamaAdapter.warm_up)은 inner에 있을 때만 노출한다.
        # factory.warm_up_llm_adapter가 getattr로 찾는다.
        warm_up = getattr(inner, "warm_up", None)
        if callable(warm_up):
            self.warm_up = warm_up

    @property
    def inner(self) -> LLMAdapter:
        return self._inner

    @property
    def interactive_in_flight(self) -> int:
        return self._interactive_in_flight

    # --- interactive ---

    async def generate_follow_up(self, request: FollowUpRequest) -> FollowUpQuestion:
        self._interactive_in_flight += 1
        self._notify()
        try:
            return await self._inner.generate_follow_up(request)
        finally:
            self._interactive_in_flight -= 1
            self._last_interactive_finished = self._clock()
            self._notify()

    # --- background ---

    async def evaluate_answer(self, request: AnswerEvaluationRequest) -> AnswerEvaluation:
        return await self._run_background(
            "evaluate_answer", lambda: self._inner.evaluate_answer(request)
        )

    async def generate_report(self, request: ReportRequest) -> ReportResult:
        return await self._run_background(
            "generate_report", lambda: self._inner.generate_report(request)
        )

    async def aclose(self) -> None:
        await self._inner.aclose()

    async def _run_background(self, operation: str, call: Callable[[], Awaitable[T]]) -> T:
        entered = self._clock()
        async with self._background_semaphore:
            starved = await self._wait_for_turn()
            wait_ms = round((self._clock() - entered) * 1000)
            extra = {"llmOperation": operation, "llmQueueWaitMs": wait_ms}
            if starved:
                logger.warning("LLM 백그라운드 대기 상한 도달, 꼬리질문과 겹쳐 시작", extra=extra)
            else:
                logger.info("LLM 백그라운드 호출 시작", extra=extra)
            return await call()

    async def _wait_for_turn(self) -> bool:
        """호출 차례를 기다린다. 상한에 걸려 진행하면 True."""
        deadline = self._clock() + self._background_max_wait_seconds
        if self._background_delay_seconds > 0:
            await self._sleep(
                min(self._background_delay_seconds, self._background_max_wait_seconds)
            )
        while True:
            now = self._clock()
            if now >= deadline:
                return self._blocked(now)
            if self._interactive_in_flight > 0:
                wake_at = deadline
            elif self._last_interactive_finished is None:
                return False
            else:
                quiet_until = self._last_interactive_finished + self._background_quiet_seconds
                if now >= quiet_until:
                    return False
                wake_at = min(quiet_until, deadline)
            await self._wait_changed(wake_at - now)

    def _blocked(self, now: float) -> bool:
        """상한 시점에 아직 interactive 때문에 막혀 있었는지."""
        if self._interactive_in_flight > 0:
            return True
        if self._last_interactive_finished is None:
            return False
        return now < self._last_interactive_finished + self._background_quiet_seconds

    async def _wait_changed(self, seconds: float) -> None:
        """상태가 바뀌거나 `seconds`가 지날 때까지 기다린다."""
        event = self._changed
        waiter = asyncio.ensure_future(event.wait())
        sleeper = asyncio.ensure_future(self._sleep(seconds))
        try:
            await asyncio.wait({waiter, sleeper}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            waiter.cancel()
            sleeper.cancel()

    def _notify(self) -> None:
        """기다리는 background를 깨운다. 이벤트를 새로 바꿔 다음 대기가 바로 끝나지 않게 한다."""
        event = self._changed
        self._changed = asyncio.Event()
        event.set()

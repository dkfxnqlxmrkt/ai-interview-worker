"""LLM 호출 우선순위 게이트. 꼬리질문(동기 API)을 채점·리포트(Kafka, 비동기)보다 먼저 처리한다.

CPU Ollama는 요청을 하나씩 처리하고 처리 중인 요청을 선점할 수 없다. 채점이 먼저 Ollama를
잡으면 바로 뒤에 들어온 꼬리질문이 타임아웃(`llm_timeout_seconds`)으로 MAIN 대체된다.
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

세션 게이트(`SessionGate`, answer.submitted 채점 경로 전용):
- 고정 delay만으로는 사용자가 답변 제출 뒤 delay보다 늦게 다음 질문을 요청할 때 채점이 먼저
  Ollama를 잡는다(실측: 꼬리질문 4건 모두 8s 타임아웃 → MAIN 대체). 그래서 답변 채점은
  "그 세션의 다음 질문 응답이 끝날 때까지" 기다린다.
- `note_question_served(session_id, next_step)`: `/questions/next` 처리가 끝날 때(성공·대체·실패
  모두) 그 요청의 `nextStep`을 기록한다. 세션별로 응답이 끝난 최대 `nextStep`만 남긴다.
- `note_session_finished`: `interview.completed` 처리 시작 시 기록(다음 질문이 더 없음).
- `wait_for_next_question(session_id, answered_step)`: 기록된 최대 `nextStep` > `answered_step`
  (답변한 문항 다음 질문의 응답이 끝남) / 세션 종료 기록 / 상한(`session_wait_seconds`) 중 먼저
  오는 것까지 기다린다. 세마포어 밖에서 기다리므로 다른 세션 채점을 막지 않는다.
- 판정은 시각이 아니라 문항 순번으로 한다. 이벤트 소비보다 먼저 끝난 다음 질문 응답도 잡히고,
  질문을 받자마자 답해도 "그 질문을 낸 응답"(nextStep == answered_step)으로는 풀리지 않는다.
  Core API 발행 지연·시계 오차와도 무관하다.
- `evaluate_answer_after_session_wait`: 세션 대기를 마친 채점 호출. 고정 delay는 건너뛰고
  interactive 진행 중·quiet 대기와 굶주림 상한은 그대로 적용한다.
- 대기 상한·경과 시간·세션 기록 정리는 모두 단조 시계(`clock`)로 잰다.
- 세션 상태는 프로세스 메모리. 마지막 기록 뒤 `session_retention_seconds`(30분)가 지난 항목은
  다음 기록 때 지운다.
"""

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Protocol, TypeVar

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

# 답변 채점이 그 세션의 다음 질문 응답을 기다리는 최대 시간 (`LLM_BACKGROUND_SESSION_WAIT_SECONDS`)
DEFAULT_SESSION_WAIT_SECONDS = 30.0
# 세션 기록 보관 시간. 이보다 오래 갱신이 없는 세션은 다음 기록 때 지운다
DEFAULT_SESSION_RETENTION_SECONDS = 30 * 60.0

T = TypeVar("T")

Clock = Callable[[], float]
Sleep = Callable[[float], Awaitable[Any]]


class SessionWaitResult(StrEnum):
    SERVED = "SERVED"  # 답변한 문항 다음 질문(nextStep > answered_step)의 응답이 끝났다
    FINISHED = "FINISHED"  # 면접 종료(interview.completed)가 기록됐다
    TIMEOUT = "TIMEOUT"  # 상한까지 둘 다 없었다
    DISABLED = "DISABLED"  # 상한이 0(fake provider 등) — 기다리지 않는다


class SessionGate(Protocol):
    """세션 단위 대기. `PriorityLLMAdapter`가 구현한다. (`LLMAdapter` 프로토콜과 별개)"""

    def note_question_served(self, session_id: int, next_step: int) -> None: ...

    def note_session_finished(self, session_id: int) -> None: ...

    async def wait_for_next_question(
        self, session_id: int, answered_step: int
    ) -> SessionWaitResult: ...

    async def evaluate_answer_after_session_wait(
        self, request: AnswerEvaluationRequest
    ) -> AnswerEvaluation: ...


@dataclass
class _SessionState:
    updated_at: float  # 단조 시계. 보관 시간 정리용
    max_served_step: int | None = None
    finished: bool = False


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
        session_wait_seconds: float = DEFAULT_SESSION_WAIT_SECONDS,
        session_retention_seconds: float = DEFAULT_SESSION_RETENTION_SECONDS,
        clock: Clock = time.monotonic,
        sleep: Sleep = asyncio.sleep,
    ) -> None:
        if background_concurrency < 1:
            raise ValueError("background_concurrency는 1 이상이어야 한다")
        self._inner = inner
        self._background_delay_seconds = background_delay_seconds
        self._background_quiet_seconds = background_quiet_seconds
        self._background_max_wait_seconds = background_max_wait_seconds
        self._session_wait_seconds = session_wait_seconds
        self._session_retention_seconds = session_retention_seconds
        self._clock = clock
        self._sleep = sleep
        self._sessions: dict[int, _SessionState] = {}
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

    async def evaluate_answer_after_session_wait(
        self, request: AnswerEvaluationRequest
    ) -> AnswerEvaluation:
        """세션 대기(`wait_for_next_question`)를 마친 answer.submitted 채점. 고정 delay 없음."""
        return await self._run_background(
            "evaluate_answer", lambda: self._inner.evaluate_answer(request), apply_delay=False
        )

    async def generate_report(self, request: ReportRequest) -> ReportResult:
        return await self._run_background(
            "generate_report", lambda: self._inner.generate_report(request)
        )

    async def aclose(self) -> None:
        await self._inner.aclose()

    # --- session gate ---

    @property
    def tracked_sessions(self) -> int:
        return len(self._sessions)

    def note_question_served(self, session_id: int, next_step: int) -> None:
        """`/questions/next`(nextStep) 응답이 끝났다(성공·대체·실패 모두). 채점 대기를 깨운다."""
        state = self._touch(session_id)
        if state.max_served_step is None or next_step > state.max_served_step:
            state.max_served_step = next_step
        self._notify()

    def note_session_finished(self, session_id: int) -> None:
        """면접이 끝났다(interview.completed). 그 세션의 채점 대기를 바로 푼다."""
        state = self._touch(session_id)
        state.finished = True
        self._notify()

    async def wait_for_next_question(
        self, session_id: int, answered_step: int
    ) -> SessionWaitResult:
        """`answered_step` 다음 질문의 응답 종료·면접 종료·상한 중 먼저 오는 것까지 기다린다.

        세마포어 밖에서 기다린다. 결과와 대기 시간을 INFO 로그로 남긴다(sessionId만, 원문 없음).
        """
        entered = self._clock()
        if self._session_wait_seconds <= 0:
            result = SessionWaitResult.DISABLED
        else:
            deadline = entered + self._session_wait_seconds
            while True:
                found = self._session_released(session_id, answered_step)
                if found is not None:
                    result = found
                    break
                now = self._clock()
                if now >= deadline:
                    result = SessionWaitResult.TIMEOUT
                    break
                await self._wait_changed(deadline - now)
        logger.info(
            "LLM 세션 대기 종료",
            extra={
                "sessionId": session_id,
                "llmSessionWaitResult": result.value,
                "llmSessionWaitMs": round((self._clock() - entered) * 1000),
            },
        )
        return result

    def _session_released(self, session_id: int, answered_step: int) -> SessionWaitResult | None:
        state = self._sessions.get(session_id)
        if state is None:
            return None
        if state.max_served_step is not None and state.max_served_step > answered_step:
            return SessionWaitResult.SERVED
        if state.finished:
            return SessionWaitResult.FINISHED
        return None

    def _touch(self, session_id: int) -> _SessionState:
        """세션 기록을 갱신하고, 보관 시간이 지난 다른 세션 기록을 지운다."""
        now = self._clock()
        expired = [
            sid
            for sid, state in self._sessions.items()
            if now - state.updated_at > self._session_retention_seconds
        ]
        for sid in expired:
            del self._sessions[sid]
        state = self._sessions.get(session_id)
        if state is None:
            state = self._sessions[session_id] = _SessionState(updated_at=now)
        else:
            state.updated_at = now
        return state

    # --- background 공통 ---

    async def _run_background(
        self, operation: str, call: Callable[[], Awaitable[T]], *, apply_delay: bool = True
    ) -> T:
        entered = self._clock()
        async with self._background_semaphore:
            starved = await self._wait_for_turn(apply_delay=apply_delay)
            wait_ms = round((self._clock() - entered) * 1000)
            extra = {"llmOperation": operation, "llmQueueWaitMs": wait_ms}
            if starved:
                logger.warning("LLM 백그라운드 대기 상한 도달, 꼬리질문과 겹쳐 시작", extra=extra)
            else:
                logger.info("LLM 백그라운드 호출 시작", extra=extra)
            return await call()

    async def _wait_for_turn(self, *, apply_delay: bool = True) -> bool:
        """호출 차례를 기다린다. 상한에 걸려 진행하면 True."""
        deadline = self._clock() + self._background_max_wait_seconds
        if apply_delay and self._background_delay_seconds > 0:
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

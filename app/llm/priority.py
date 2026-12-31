"""LLM 호출 우선순위 게이트. 꼬리질문(동기 API)을 채점·리포트(Kafka, 비동기)보다 먼저 처리한다.

CPU Ollama는 요청을 하나씩 처리하고 처리 중인 요청을 선점할 수 없다. 채점이 먼저 Ollama를
잡으면 바로 뒤에 들어온 꼬리질문이 타임아웃(`llm_timeout_seconds`)으로 MAIN 대체된다.
(실측 2026-12-10, qwen2.5:3b CPU: 꼬리질문 단독 7.2s, 채점과 동시이면 8s 초과)

- interactive(`generate_follow_up`): 기다리지 않고 바로 inner를 호출한다. 진행 중 건수와
  마지막 종료 시각만 기록한다.
- background(`evaluate_answer`, `generate_report`): 실행 자리(전체 Pod 합계 N건) 획득 → delay 대기 →
  interactive가 진행 중이 아니고 마지막 interactive 종료 후 quiet가 지날 때까지 대기 → inner 호출.
  대기는 inner 호출 전이므로 inner의 LLM 타임아웃에 포함되지 않는다.
- 굶주림 방지: 자리 획득 후 `background_max_wait_seconds`가 지나면 interactive 상태와
  무관하게 진행한다.
- 상태 변화는 `asyncio.Event` 교체로 알린다(바쁜 폴링 없음). 알림이 동기 함수라 예외·취소
  경로(finally)에서도 await 없이 카운트를 복구할 수 있다.
- 로그에는 작업 이름과 대기 시간만 남긴다. (프롬프트·답변·LLM 원문 금지)

꼬리질문 선점(AIS-51):
- 시작 전 양보만으로는 이미 실행 중인 채점(22~37s)·리포트(약 70s)가 Ollama를 끝까지 잡아
  뒤에 온 꼬리질문이 타임아웃으로 MAIN 대체된다. 그래서 `generate_follow_up`이 시작되면
  실행 중인 background inner 호출(Task)을 `cancel()`한다. httpx 요청이 끊기면 Ollama는 생성을
  멈춘다. 꼬리질문끼리는 취소하지 않는다(취소 대상은 background 실행 목록뿐).
- 선점은 실패가 아니라 양보다. 호출자에게 예외를 올리지 않고, 자리를 쥔 채 다시 차례
  (`_wait_for_turn`, interactive 종료 + quiet. 고정 delay는 첫 시도만)를 기다린 뒤 같은 요청을
  처음부터 다시 실행한다. 그래서 동시 N건 의미가 유지된다.
- 선점 취소와 바깥 취소(Consumer 종료·처리 예산 초과)를 구분한다. inner를 별도 Task로 돌리고
  `asyncio.wait`로 기다리므로, inner가 취소돼도 바깥 Task에는 CancelledError가 오지 않는다.
  선점은 `_BackgroundRun.preempted` 표시 + `task.cancelled()`로만 판단한다. 바깥 Task가 취소되면
  `asyncio.wait`에서 CancelledError가 나므로 inner를 취소·정리한 뒤 그대로 다시 던진다
  (바깥 `asyncio.timeout`이 처리 예산 초과를 TimeoutError로 바꿀 수 있게 uncancel하지 않는다).
- per-call LLM 타임아웃(채점 60s·리포트 120s)은 inner(OllamaAdapter) 안의 `asyncio.timeout`이라
  시도마다 새로 잰다. 버린 실행·대기 시간은 다음 시도의 타임아웃을 소모하지 않는다. 선점 취소는
  타임아웃이 만료되기 전 취소라 `asyncio.timeout`이 TimeoutError로 바꾸지 않고, OllamaAdapter는
  CancelledError를 감싸지 않으므로 LLMTimeoutError·LLMUnavailableError로 둔갑하지 않는다.
- 예산 기반 선점(기아·예산 초과 방지): Kafka 메시지 처리 데드라인(`app/core/deadline.py`,
  `MessageProcessor`가 바인딩)이 있으면, 남은 예산에서 뒤에 이어질 작업의 예약 시간
  (`ReportService`가 바인딩한 뒤 호출들의 타임아웃 합 + 뒤 호출 수 × 호출당 대기 상한
  `delay + background_max_wait_seconds`)을 뺀 값이 재실행 비용 상한(`_rerun_cost_seconds`)
  이상인 실행만 선점한다. 부족하면 선점하지 않고 끝까지 실행한다(그 사이 꼬리질문은 기존처럼
  타임아웃 시 MAIN 대체). 리포트는 대체 경로가 없어 선점 때문에 예산(480s)을 넘기면 세션이
  FAILED가 되므로, 꼬리질문 1건 MAIN 대체보다 손해가 크다. 예산 보장은 이 데드라인 검사가 한다.
  데드라인·예약 시간은 inner Task를 만들 때(=실행 기록 생성 시) 읽는다.
- 보조 안전장치: 호출 1건당 선점은 `max_preemptions`회까지(데드라인 없는 컨텍스트에서는 이것만
  적용). 0이면 선점을 끄고 기존 동작과 같다(fake provider).
- 선점 로그는 INFO(`llmOperation`, `llmPreemptCount` 누적 횟수, `llmDiscardedMs` 버린 실행 시간).
  예산 부족으로 선점을 건너뛰면 실행당 1회 INFO(`llmRemainingBudgetMs`, `llmReservedMs`,
  `llmReservedCalls`, `llmRerunCostMs`),
  횟수 상한 때문에 건너뛰면 실행당 1회 WARNING을 남긴다.

Pod 간 공유(AIS-64, `GateCoordinator`, app/llm/coordination.py):
- 실행 자리, 다른 Pod의 꼬리질문 시작·종료, 세션 진행 확인은 `coordinator`가 맡는다. 기본은
  프로세스 내 구현이고, 실제 LLM이면 factory가 PostgreSQL 구현(app/llm/pg_coordination.py)을 넣는다.
- 다른 Pod의 꼬리질문도 이 프로세스의 꼬리질문처럼 background를 선점하고 차례 대기를 막는다.
  종료 알림이 유실돼도 꼬리질문 타임아웃 + 2초가 지나면 끝난 것으로 본다.
- 동시 N건은 보장이 아니라 대기 상한 안에서의 목표다. 자리는 "남은 처리 예산 - 뒤 작업 예약 -
  이번 호출 비용"까지만 기다리고(`_slot_wait_seconds`), 넘으면 WARNING을 남기고 자리 없이 진행한다.
  기다리다 예산을 넘겨 세션이 FAILED가 되는 것이 겹쳐 실행하는 것보다 손해가 크다. 상한이 0
  이하여도 한 번은 시도한다. 데드라인 없는 호출은 상한 없이 기다린다.
  자리 대기가 예약 시간을 쓰지 않으므로 선점 판단식에는 넣지 않는다.
- 자리 없이 진행한 호출도 차례 대기·선점 규칙이 같다. 단, 기본값에서는 상한에 걸린 시점의 남은 예산
  (채점 123s·리포트 183s + 예약)이 재실행 비용(136s·196s)보다 작아 예산 규칙으로 선점되지 않는다.

세션 게이트(`SessionGate`, answer.submitted 채점 경로 전용):
- 고정 delay만으로는 사용자가 답변 제출 뒤 delay보다 늦게 다음 질문을 요청할 때 채점이 먼저
  Ollama를 잡는다(실측: 꼬리질문 4건 모두 8s 타임아웃 → MAIN 대체). 그래서 답변 채점은
  "그 세션의 다음 질문 응답이 끝날 때까지" 기다린다.
- `note_question_served(session_id, next_step)`: `/questions/next` 처리가 끝날 때(성공·대체·실패
  모두) 그 요청의 `nextStep`을 기록한다. 세션별로 응답이 끝난 최대 `nextStep`만 남긴다.
- `note_session_finished`: `interview.completed` 처리 시작 시 기록(다음 질문이 더 없음).
- `wait_for_next_question(session_id, answered_step)`: 기록된 최대 `nextStep` > `answered_step`
  (답변한 문항 다음 질문의 응답이 끝남) / 세션 종료 기록 / 상한(`session_wait_seconds`) 중 먼저
  오는 것까지 기다린다. 자리를 얻기 전에 기다리므로 다른 세션 채점을 막지 않는다.
- 판정은 시각이 아니라 문항 순번으로 한다. 이벤트 소비보다 먼저 끝난 다음 질문 응답도 잡히고,
  질문을 받자마자 답해도 "그 질문을 낸 응답"(nextStep == answered_step)으로는 풀리지 않는다.
  Core API 발행 지연·시계 오차와도 무관하다.
- `evaluate_answer_after_session_wait`: 세션 대기를 마쳤거나 대기가 필요 없는(scoring.requested,
  다음 질문이 저장된 뒤에 요청됨) 채점 호출. 고정 delay는 건너뛰고
  interactive 진행 중·quiet 대기와 굶주림 상한은 그대로 적용한다.
- 대기 상한·경과 시간·세션 기록 정리는 모두 단조 시계(`clock`)로 잰다.
- 메모리 기록은 빠른 경로다. 없으면 공유 저장소(DB의 세션 상태·문항 순번)를 바로 확인하고,
  기다리는 동안 `SESSION_POLL_SECONDS`마다 다시 확인한다(다른 Pod가 받은 다음 질문·종료).
- 마지막 기록 뒤 `session_retention_seconds`(30분)가 지난 항목은
  다음 기록 때 지운다.
"""

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Protocol, TypeVar

from app.core.deadline import get_processing_deadline, get_reservation
from app.llm.base import (
    AnswerEvaluation,
    AnswerEvaluationRequest,
    FollowUpQuestion,
    FollowUpRequest,
    LLMAdapter,
    ReportRequest,
    ReportResult,
)
from app.llm.coordination import (
    Clock,
    GateCoordinator,
    LocalCoordinator,
    SessionWaitResult,
    Sleep,
)

logger = logging.getLogger(__name__)

# background가 interactive 때문에 밀릴 수 있는 최대 시간(자리 획득 시점부터, delay 포함).
# Kafka 메시지 처리 예산(기본 480s) 안에서 채점·리포트가 끝나도록 짧게 둔다.
DEFAULT_BACKGROUND_MAX_WAIT_SECONDS = 60.0

# 답변 채점이 그 세션의 다음 질문 응답을 기다리는 최대 시간 (`LLM_BACKGROUND_SESSION_WAIT_SECONDS`)
DEFAULT_SESSION_WAIT_SECONDS = 30.0
# 세션 기록 보관 시간. 이보다 오래 갱신이 없는 세션은 다음 기록 때 지운다
DEFAULT_SESSION_RETENTION_SECONDS = 30 * 60.0
# background 호출 1건이 꼬리질문에 선점될 수 있는 최대 횟수 (`LLM_BACKGROUND_MAX_PREEMPTIONS`).
# 보조 안전장치다. 처리 예산 보장은 데드라인 검사(`_rerun_cost_seconds`)가 한다
DEFAULT_MAX_PREEMPTIONS = 3
# 재실행 비용 계산용 타임아웃 기본값. Settings 기본값과 같다(factory가 실제 설정값을 넘긴다)
DEFAULT_FOLLOW_UP_TIMEOUT_SECONDS = 11.0
DEFAULT_EVALUATION_TIMEOUT_SECONDS = 60.0
DEFAULT_REPORT_TIMEOUT_SECONDS = 120.0

# 다른 프로세스의 꼬리질문을 진행 중으로 보는 최대 시간 = 꼬리질문 타임아웃 + 이 값.
# 종료 알림이 유실되거나 그 Pod가 죽어도 background가 계속 막히지 않게 한다
REMOTE_INTERACTIVE_MARGIN_SECONDS = 2.0
# 세션 대기 중 공유 저장소(DB)를 다시 확인하는 간격
SESSION_POLL_SECONDS = 1.0

T = TypeVar("T")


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


@dataclass(eq=False)
class _BackgroundRun:
    """실행 중인 background inner 호출 1건(시도 1회). 꼬리질문이 선점할 때 찾는다."""

    operation: str
    task: asyncio.Task[Any]
    started_at: float  # 단조 시계. 버린 실행 시간 계산용
    preemptible: bool  # 선점 횟수 상한에 도달한 시도는 False (끝까지 실행)
    deadline: float | None  # 메시지 처리 데드라인(단조 시계). Consumer 밖이면 None
    reserved: float  # 이 호출 뒤에 이어질 작업의 예약 시간(초). 선점 판단 때 남은 예산에서 뺀다
    reserved_calls: int  # 예약에 포함된 뒤 호출 수 (로그용)
    rerun_cost: float  # 이 실행을 선점하면 재실행이 끝날 때까지 걸릴 수 있는 최대 시간(초)
    preempted: bool = False
    skip_logged: bool = False  # 선점을 건너뛴 로그는 실행당 1회만


def _consume_result(task: asyncio.Task[Any]) -> None:
    """바깥 취소로 결과를 읽지 않고 버린 inner Task의 예외를 읽어 경고 로그를 막는다."""
    if not task.cancelled():
        task.exception()


class PriorityLLMAdapter:
    """`LLMAdapter`를 감싸 꼬리질문을 우선하는 어댑터. 프로세스에서 하나만 만들어 공유한다.

    `coordinator`가 없으면 `background_concurrency`로 프로세스 안에서만 조율한다.
    """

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
        max_preemptions: int = DEFAULT_MAX_PREEMPTIONS,
        follow_up_timeout_seconds: float = DEFAULT_FOLLOW_UP_TIMEOUT_SECONDS,
        evaluation_timeout_seconds: float = DEFAULT_EVALUATION_TIMEOUT_SECONDS,
        report_timeout_seconds: float = DEFAULT_REPORT_TIMEOUT_SECONDS,
        clock: Clock = time.monotonic,
        sleep: Sleep = asyncio.sleep,
        coordinator: GateCoordinator | None = None,
    ) -> None:
        self._coordinator = coordinator or LocalCoordinator(
            background_concurrency, clock=clock, sleep=sleep
        )
        self._coordinator.attach(self._remote_started, self._remote_finished)
        # 다른 프로세스에서 진행 중인 꼬리질문 토큰 → 만료 시각(단조 시계)
        self._remote_interactive: dict[str, float] = {}
        if max_preemptions < 0:
            raise ValueError("max_preemptions는 0 이상이어야 한다")
        self._max_preemptions = max_preemptions
        self._follow_up_timeout_seconds = follow_up_timeout_seconds
        self._operation_timeouts = {
            "evaluate_answer": evaluation_timeout_seconds,
            "generate_report": report_timeout_seconds,
        }
        self._background_runs: set[_BackgroundRun] = set()
        self._inner = inner
        self._background_delay_seconds = background_delay_seconds
        self._background_quiet_seconds = background_quiet_seconds
        self._background_max_wait_seconds = background_max_wait_seconds
        self._session_wait_seconds = session_wait_seconds
        self._session_retention_seconds = session_retention_seconds
        self._clock = clock
        self._sleep = sleep
        self._sessions: dict[int, _SessionState] = {}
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

    async def start(self) -> None:
        await self._coordinator.start()

    # --- interactive ---

    @property
    def background_running(self) -> int:
        """실행 중인 background inner 호출 수 (테스트·진단용)."""
        return len(self._background_runs)

    async def generate_follow_up(self, request: FollowUpRequest) -> FollowUpQuestion:
        self._interactive_in_flight += 1
        token = self._coordinator.interactive_started()
        self._preempt_background()
        self._notify()
        try:
            return await self._inner.generate_follow_up(request)
        finally:
            self._interactive_in_flight -= 1
            self._last_interactive_finished = self._clock()
            self._coordinator.interactive_finished(token)
            self._notify()

    def _remote_started(self, token: str) -> None:
        """다른 프로세스에서 꼬리질문이 시작됐다. 이 프로세스의 background를 선점한다."""
        self._remote_interactive[token] = (
            self._clock() + self._follow_up_timeout_seconds + REMOTE_INTERACTIVE_MARGIN_SECONDS
        )
        self._preempt_background()
        self._notify()

    def _remote_finished(self, token: str) -> None:
        self._remote_interactive.pop(token, None)
        self._last_interactive_finished = self._clock()
        self._notify()

    def _remote_busy_until(self, now: float) -> float | None:
        """다른 프로세스의 꼬리질문이 진행 중이면 늦어도 끝난 것으로 볼 시각. 만료된 것은 지운다."""
        self._remote_interactive = {
            token: expires for token, expires in self._remote_interactive.items() if expires > now
        }
        return max(self._remote_interactive.values(), default=None)

    # --- background ---

    async def evaluate_answer(self, request: AnswerEvaluationRequest) -> AnswerEvaluation:
        return await self._run_background(
            "evaluate_answer", lambda: self._inner.evaluate_answer(request)
        )

    async def evaluate_answer_after_session_wait(
        self, request: AnswerEvaluationRequest
    ) -> AnswerEvaluation:
        """세션 대기를 마친 answer.submitted 채점과 scoring.requested 채점. 고정 delay 없음."""
        return await self._run_background(
            "evaluate_answer", lambda: self._inner.evaluate_answer(request), apply_delay=False
        )

    async def generate_report(self, request: ReportRequest) -> ReportResult:
        return await self._run_background(
            "generate_report", lambda: self._inner.generate_report(request)
        )

    async def aclose(self) -> None:
        try:
            await self._inner.aclose()
        finally:
            await self._coordinator.aclose()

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

        이 프로세스의 기록을 먼저 보고, 없으면 공유 저장소(DB)를 확인한다. 다른 Pod가 받은
        다음 질문·종료도 잡히고, 이미 풀린 세션이면 재시도에서 다시 기다리지 않는다.
        자리를 얻기 전에 기다린다. 결과와 대기 시간을 INFO 로그로 남긴다(sessionId만, 원문 없음).
        """
        entered = self._clock()
        if self._session_wait_seconds <= 0:
            result = SessionWaitResult.DISABLED
        else:
            deadline = entered + self._session_wait_seconds
            while True:
                found = self._session_released(
                    session_id, answered_step
                ) or await self._coordinator.session_released(session_id, answered_step)
                if found is not None:
                    result = found
                    break
                now = self._clock()
                if now >= deadline:
                    result = SessionWaitResult.TIMEOUT
                    break
                await self._wait_changed(min(deadline - now, SESSION_POLL_SECONDS))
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
        # 첫 시도는 자리 대기부터, 재실행은 선점된 실행이 끝난 시점부터 잰다
        # (llmQueueWaitMs에 버린 실행 시간이 섞이지 않게)
        attempt_entered = self._clock()
        preemptions = 0
        release = await self._coordinator.acquire_slot(self._slot_wait_seconds(operation))
        if release is None:
            deadline = get_processing_deadline()
            now = self._clock()
            logger.warning(
                "LLM 백그라운드 자리 대기 상한 도달, 자리 없이 진행",
                extra={
                    "llmOperation": operation,
                    "llmSlotWaitMs": round((now - attempt_entered) * 1000),
                    "llmRemainingBudgetMs": (
                        None if deadline is None else round((deadline - now) * 1000)
                    ),
                },
            )
        try:
            while True:
                # 고정 delay는 첫 시도만. 선점 뒤에는 꼬리질문 종료 + quiet만 기다린다
                starved = await self._wait_for_turn(apply_delay=apply_delay and preemptions == 0)
                wait_ms = round((self._clock() - attempt_entered) * 1000)
                extra: dict[str, Any] = {"llmOperation": operation, "llmQueueWaitMs": wait_ms}
                if preemptions:
                    extra["llmPreemptCount"] = preemptions
                if starved:
                    logger.warning(
                        "LLM 백그라운드 대기 상한 도달, 꼬리질문과 겹쳐 시작", extra=extra
                    )
                else:
                    logger.info("LLM 백그라운드 호출 시작", extra=extra)
                run = await self._run_once(
                    operation, call, preemptible=preemptions < self._max_preemptions
                )
                if not (run.preempted and run.task.cancelled()):
                    return run.task.result()
                preemptions += 1
                attempt_entered = self._clock()
                logger.info(
                    "LLM 백그라운드 호출 선점됨, 꼬리질문 뒤 다시 실행",
                    extra={
                        "llmOperation": operation,
                        "llmPreemptCount": preemptions,
                        "llmDiscardedMs": round((attempt_entered - run.started_at) * 1000),
                    },
                )
        finally:
            if release is not None:
                release()

    def _slot_wait_seconds(self, operation: str) -> float | None:
        """실행 자리를 기다릴 수 있는 최대 시간(초). 데드라인이 없으면 None(무제한).

        = 남은 처리 예산 - 뒤 작업 예약 시간 - 이번 호출 비용(시작 전 대기 상한 + 호출 타임아웃)
        자리를 기다리다 예산을 넘겨 세션이 FAILED가 되는 것보다 겹쳐 실행하는 손해가 작다.
        """
        deadline = get_processing_deadline()
        if deadline is None:
            return None
        cost = self._per_call_wait_cap_seconds + self._operation_timeouts[operation]
        return deadline - self._clock() - self._reserved_seconds() - cost

    def _reserved_seconds(self) -> float:
        """뒤 호출들의 타임아웃 합 + 호출마다 시작 전 대기 상한(delay + 차례 대기 상한)."""
        reservation = get_reservation()
        return reservation.seconds + reservation.calls * self._per_call_wait_cap_seconds

    async def _run_once(
        self, operation: str, call: Callable[[], Awaitable[T]], *, preemptible: bool
    ) -> _BackgroundRun:
        """inner 호출 1회를 Task로 돌려 끝날 때까지 기다린다. 끝난 실행 기록을 반환한다.

        inner Task가 (선점으로) 취소돼도 여기서는 예외가 나지 않는다(`asyncio.wait`).
        바깥 Task가 취소되면 inner를 취소하고 끝나길 기다린 뒤 CancelledError를 다시 던진다.
        """

        async def invoke() -> T:
            return await call()

        # 데드라인은 Task 생성 시 복사되는 컨텍스트와 같은 값을 여기서 읽는다
        deadline = get_processing_deadline()
        reservation = get_reservation()
        reserved = self._reserved_seconds()
        task = asyncio.create_task(invoke())  # contextvars(traceId·데드라인)는 복사된다
        task.add_done_callback(_consume_result)
        run = _BackgroundRun(
            operation,
            task,
            self._clock(),
            preemptible,
            deadline=deadline,
            reserved=reserved,
            reserved_calls=reservation.calls,
            rerun_cost=self._rerun_cost_seconds(operation),
        )
        self._background_runs.add(run)
        try:
            await asyncio.wait({task})
        except asyncio.CancelledError:
            task.cancel()
            # inner 정리를 기다린다. 이 대기 중 다시 취소돼도 inner는 이미 취소 요청됐다
            await asyncio.wait({task})
            raise
        finally:
            self._background_runs.discard(run)
        return run

    @property
    def _per_call_wait_cap_seconds(self) -> float:
        """background 호출 1건의 시작 전 대기 상한(초) = delay + 차례 대기 상한 (기본 3 + 60).

        `_wait_for_turn`은 delay를 차례 대기 상한 안에서 기다리므로 실제 상한은 더 작다(여유분).
        """
        return self._background_delay_seconds + self._background_max_wait_seconds

    def _rerun_cost_seconds(self, operation: str) -> float:
        """선점 시점부터 재실행이 끝날 때까지 걸릴 수 있는 최대 시간(초). 최악 기준으로 더한다.

        = 지금 시작한 꼬리질문이 끝날 때까지(꼬리질문 타임아웃 `LLM_TIMEOUT_SECONDS`)
        + 그 뒤 quiet(`LLM_BACKGROUND_QUIET_SECONDS`)
        + 차례 대기 상한(`background_max_wait_seconds`, 다른 세션 꼬리질문이 이어질 때 최대)
        + 재실행 자체(작업별 per-call 타임아웃: 채점 60s·리포트 120s)
        기본값: 채점 11 + 5 + 60 + 60 = 136s, 리포트 11 + 5 + 60 + 120 = 196s.
        차례 대기 상한은 꼬리질문·quiet 대기를 이미 포함하므로 앞의 두 항은 여유분이다.
        """
        call_timeout = self._operation_timeouts.get(
            operation, max(self._operation_timeouts.values())
        )
        return (
            self._follow_up_timeout_seconds
            + self._background_quiet_seconds
            + self._background_max_wait_seconds
            + call_timeout
        )

    def _preempt_background(self) -> None:
        """꼬리질문 시작: 실행 중인 background inner 호출을 취소한다.

        선점하지 않는 실행: 횟수 상한 도달(`preemptible=False`), `데드라인 - 지금 - 예약 시간`이
        재실행 비용 상한보다 작은 실행. 건너뛴 사유 로그는 실행당 1회만 남긴다.
        """
        if self._max_preemptions == 0:  # 선점 끔(fake provider). 로그도 남기지 않는다
            return
        now = self._clock()
        for run in self._background_runs:
            if run.preempted or run.task.done():
                continue
            if not run.preemptible:
                if not run.skip_logged:
                    run.skip_logged = True
                    logger.warning(
                        "LLM 백그라운드 선점 상한 도달, 꼬리질문과 겹쳐 실행",
                        extra={
                            "llmOperation": run.operation,
                            "llmMaxPreemptions": self._max_preemptions,
                        },
                    )
                continue
            if run.deadline is not None and run.deadline - now - run.reserved < run.rerun_cost:
                if not run.skip_logged:
                    run.skip_logged = True
                    logger.info(
                        "LLM 백그라운드 처리 예산 부족, 선점하지 않고 끝까지 실행",
                        extra={
                            "llmOperation": run.operation,
                            "llmRemainingBudgetMs": round((run.deadline - now) * 1000),
                            "llmReservedMs": round(run.reserved * 1000),
                            "llmReservedCalls": run.reserved_calls,
                            "llmRerunCostMs": round(run.rerun_cost * 1000),
                        },
                    )
                continue
            # cancel()이 False면 이미 끝난 Task다. 그 결과는 그대로 쓴다
            run.preempted = run.task.cancel()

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
            remote_until = self._remote_busy_until(now)
            if self._interactive_in_flight > 0:
                wake_at = deadline
            elif remote_until is not None:
                wake_at = min(remote_until, deadline)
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
        if self._interactive_in_flight > 0 or self._remote_busy_until(now) is not None:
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

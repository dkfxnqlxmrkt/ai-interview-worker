"""AIS-64 게이트 조율: 자리 대기 상한, 다른 Pod의 꼬리질문, DB 세션 판정. 가짜 시계를 쓴다."""

import asyncio
import logging

import pytest
from psycopg.conninfo import conninfo_to_dict

from app.core.config import Settings
from app.core.deadline import bind_processing_deadline, bind_reservation
from app.llm.coordination import LocalCoordinator, SessionWaitResult
from app.llm.factory import create_llm_adapter, wrap_with_priority
from app.llm.pg_coordination import PgCoordinator
from app.llm.priority import PriorityLLMAdapter
from tests.unit.test_llm_preemption import PreemptibleLLM, follow_up_round, make
from tests.unit.test_llm_priority import EVALUATION, FOLLOW_UP, REPORT, FakeTime, settle

BUDGET = 480.0
BYPASS_MESSAGE = "LLM 백그라운드 자리 대기 상한 도달, 자리 없이 진행"


class RemoteCoordinator(LocalCoordinator):
    """다른 Pod의 알림과 DB 세션 상태를 테스트가 직접 넣는다."""

    def __init__(self, time_: FakeTime) -> None:
        super().__init__(1, clock=time_.clock, sleep=time_.sleep)
        self.session_result: SessionWaitResult | None = None

    def attach(self, on_started, on_finished) -> None:
        self.remote_start = on_started
        self.remote_end = on_finished

    async def session_released(self, session_id, answered_step):
        return self.session_result


class TimedLLM(PreemptibleLLM):
    """호출마다 정해진 시간이 걸리고, 동시에 실행된 최대 수를 센다."""

    def __init__(self, time_: FakeTime) -> None:
        super().__init__()
        self.background_gate.set()
        self._time = time_
        self.running = self.peak = 0

    async def _timed(self, seconds, call):
        self.running += 1
        self.peak = max(self.peak, self.running)
        try:
            await self._time.sleep(seconds)
            return await call
        finally:
            self.running -= 1

    async def evaluate_answer(self, request):
        return await self._timed(37, super().evaluate_answer(request))

    async def generate_report(self, request):
        return await self._timed(70, super().generate_report(request))


def bypasses(caplog):
    return [r for r in caplog.records if r.getMessage() == BYPASS_MESSAGE]


def start(adapter, time_, call="evaluate_answer", *, reserved=(0.0, 0), budget=BUDGET):
    """Kafka 메시지 처리처럼 데드라인·예약을 바인딩하고 호출을 시작한다."""
    request = REPORT if call == "generate_report" else EVALUATION
    with bind_processing_deadline(time_.now + budget), bind_reservation(*reserved):
        return asyncio.create_task(getattr(adapter, call)(request))


# --- 자리 대기 상한 ----------------------------------------------------------------


async def test_queue_within_limit_never_overlaps(caplog):
    """채점 3건 + 리포트 2건(251초) 뒤의 리포트도 자리를 지켜 기다린다."""
    time_ = FakeTime()
    inner = TimedLLM(time_)
    adapter = make(inner, time_)
    tasks = [start(adapter, time_) for _ in range(3)]
    tasks += [start(adapter, time_, "generate_report") for _ in range(3)]
    await settle()
    for _ in range(330):
        await time_.advance(1)
    assert all(task.done() for task in tasks)
    assert inner.peak == 1
    assert bypasses(caplog) == []


async def test_limit_reached_proceeds_without_slot_and_does_not_release_it(caplog):
    time_ = FakeTime()
    inner = PreemptibleLLM()
    adapter = make(inner, time_, delay=3.0, evaluation_timeout_seconds=60)
    holder = asyncio.create_task(adapter.evaluate_answer(EVALUATION))  # 데드라인 없음
    await settle()
    await time_.advance(3)
    assert inner.started == ["evaluate"]

    waiting = start(adapter, time_)
    await settle()
    await time_.advance(356.9)  # 480 - (63 + 60) = 357
    assert bypasses(caplog) == []
    await time_.advance(0.1)
    [record] = bypasses(caplog)
    assert record.levelno == logging.WARNING
    assert record.llmOperation == "evaluate_answer"
    assert record.llmSlotWaitMs == 357000
    assert record.llmRemainingBudgetMs == 123000
    await time_.advance(3)  # 자리가 없어도 시작 전 대기는 지킨다
    assert inner.started == ["evaluate", "evaluate"]

    # 자리 없이 실행한 호출이 끝나도 holder의 자리를 반납하지 않는다
    waiting.cancel()
    await settle()
    third = asyncio.create_task(adapter.evaluate_answer(EVALUATION))
    await settle()
    await time_.advance(10)
    assert inner.started == ["evaluate", "evaluate"]

    inner.background_gate.set()
    await holder
    await settle()
    await time_.advance(3)
    await third
    assert not adapter._coordinator._semaphore.locked()


async def test_bypassed_call_waits_for_quiet(caplog):
    time_ = FakeTime()
    inner = PreemptibleLLM()
    adapter = make(inner, time_, quiet=5.0, max_preemptions=0)
    holder = asyncio.create_task(adapter.evaluate_answer(EVALUATION))
    await settle()
    await follow_up_round(adapter, inner, time_)
    waiting = start(adapter, time_, budget=100.0)  # 상한이 0 이하
    await settle()
    assert len(bypasses(caplog)) == 1
    await time_.advance(4.9)
    assert inner.started == ["evaluate", "follow_up"]
    await time_.advance(0.1)
    assert inner.started == ["evaluate", "follow_up", "evaluate"]
    inner.background_gate.set()
    await asyncio.gather(holder, waiting)


@pytest.mark.parametrize(
    ("quiet", "cancelled"),
    [
        (1.0, ["evaluate", "evaluate"]),  # 남은 예산 73 >= 재실행 비용 1 + 1 + 10 + 60
        # 기본값도 이 경우다: 상한에 걸린 채점의 남은 예산 123 < 재실행 비용 136
        (5.0, ["evaluate"]),
    ],
)
async def test_bypassed_call_follows_same_preemption_rule(caplog, quiet, cancelled):
    """자리 없이 진행한 호출도 선점 대상이고, 예산 규칙은 자리를 잡은 호출과 같다."""
    time_ = FakeTime()
    inner = PreemptibleLLM()
    adapter = make(
        inner,
        time_,
        delay=3.0,
        quiet=quiet,
        follow_up_timeout_seconds=1.0,
        background_max_wait_seconds=10.0,
    )
    holder = asyncio.create_task(adapter.evaluate_answer_after_session_wait(EVALUATION))
    await settle()
    waiting = start(adapter, time_, "evaluate_answer_after_session_wait", budget=73.0)
    await settle()
    assert len(bypasses(caplog)) == 1
    assert inner.started == ["evaluate", "evaluate"]
    await follow_up_round(adapter, inner, time_)
    assert inner.cancelled == cancelled
    for task in (holder, waiting):
        task.cancel()
    await asyncio.gather(holder, waiting, return_exceptions=True)


async def test_no_deadline_waits_without_limit(caplog):
    time_ = FakeTime()
    inner = PreemptibleLLM()
    adapter = make(inner, time_)
    holder = asyncio.create_task(adapter.evaluate_answer(EVALUATION))
    await settle()
    waiting = asyncio.create_task(adapter.evaluate_answer(EVALUATION))
    await settle()
    await time_.advance(10_000)
    assert inner.started == ["evaluate"]
    assert bypasses(caplog) == []
    inner.background_gate.set()
    await asyncio.gather(holder, waiting)


async def test_report_recovery_tries_slot_once_even_if_limit_is_negative(caplog):
    """직접 채점 2문항 복구: 상한이 0 이하여도 빈 자리는 잡고, 차 있으면 바로 진행한다."""
    time_ = FakeTime()
    inner = PreemptibleLLM()
    adapter = make(inner, time_, delay=3.0)
    recovery = {"reserved": (60.0 + 120.0, 2), "budget": 420.0}

    first = start(adapter, time_, **recovery)
    await settle()
    assert adapter._coordinator._semaphore.locked()  # 빈 자리를 잡았다
    assert bypasses(caplog) == []

    second = start(adapter, time_, **recovery)
    await settle()
    [record] = bypasses(caplog)
    assert record.llmSlotWaitMs == 0
    inner.background_gate.set()
    await time_.advance(3)
    await asyncio.gather(first, second)
    assert not adapter._coordinator._semaphore.locked()


async def test_cancelled_waiter_does_not_leak_slot():
    time_ = FakeTime()
    coordinator = LocalCoordinator(1, clock=time_.clock, sleep=time_.sleep)
    release = await coordinator.acquire_slot(None)
    waiter = asyncio.create_task(coordinator.acquire_slot(100))
    await settle()
    release()  # 자리가 넘어가는 순간 취소된다
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    await settle()
    assert await coordinator.acquire_slot(0) is not None


# --- 다른 Pod의 꼬리질문 ------------------------------------------------------------


def remote_gate(time_, inner, **kwargs) -> tuple[PriorityLLMAdapter, RemoteCoordinator]:
    coordinator = RemoteCoordinator(time_)
    return make(inner, time_, coordinator=coordinator, **kwargs), coordinator


async def test_remote_follow_up_preempts_and_background_reruns_after_quiet():
    time_ = FakeTime()
    inner = PreemptibleLLM()
    adapter, remote = remote_gate(time_, inner)
    background = asyncio.create_task(adapter.evaluate_answer(EVALUATION))
    await settle()
    remote.remote_start("t1")
    await settle()
    assert inner.cancelled == ["evaluate"]
    await time_.advance(7)
    remote.remote_end("t1")
    await time_.advance(4.9)
    assert inner.started == ["evaluate"]
    inner.background_gate.set()
    await time_.advance(0.1)
    await background
    assert inner.started == ["evaluate", "evaluate"]


async def test_lost_remote_end_expires():
    """종료 알림이 유실되면 꼬리질문 타임아웃(11s) + 2s 뒤에 진행한다."""
    time_ = FakeTime()
    inner = PreemptibleLLM()
    inner.background_gate.set()
    adapter, remote = remote_gate(time_, inner)
    remote.remote_start("lost")
    background = asyncio.create_task(adapter.evaluate_answer(EVALUATION))
    await settle()
    await time_.advance(12.9)
    assert inner.started == []
    await time_.advance(0.1)
    await background


async def test_session_released_by_shared_state():
    time_ = FakeTime()
    adapter, remote = remote_gate(time_, PreemptibleLLM())
    waiting = asyncio.create_task(adapter.wait_for_next_question(1, 1))
    await settle()
    await time_.advance(5)
    assert not waiting.done()
    remote.session_result = SessionWaitResult.SERVED
    await time_.advance(1)
    assert await waiting == SessionWaitResult.SERVED
    # 재시도: 이미 풀린 세션은 시간을 쓰지 않는다
    assert await adapter.wait_for_next_question(1, 1) == SessionWaitResult.SERVED
    assert time_.now == 6


# --- 조립 -------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("provider", "expected"), [("fake", LocalCoordinator), ("ollama", PgCoordinator)]
)
async def test_only_real_provider_uses_postgres(provider, expected):
    settings = Settings(llm_provider=provider)
    wrapped = wrap_with_priority(create_llm_adapter(settings), settings, object())
    assert type(wrapped._coordinator) is expected
    await wrapped.aclose()


@pytest.mark.parametrize(
    ("worker_db", "expected"),
    [
        ({}, ("interview", "app")),
        ({"worker_db_name": "worker"}, ("worker", "ai_interview_worker")),
    ],
)
def test_gate_connects_to_worker_db(worker_db, expected):
    settings = Settings(llm_provider="ollama", db_name="interview", db_user="app", **worker_db)
    pool = object()
    coordinator = wrap_with_priority(create_llm_adapter(settings), settings, pool)._coordinator
    conninfo = conninfo_to_dict(coordinator._conninfo)
    assert (conninfo["dbname"], conninfo["user"]) == expected
    assert coordinator._repo._pool is pool  # 세션 상태는 면접 DB 풀로 읽는다


async def test_follow_up_works_while_database_is_down(caplog):
    """접속할 수 없는 DB여도 기동·꼬리질문·채점이 프로세스 내 게이트로 동작한다."""
    inner = PreemptibleLLM()
    inner.follow_up_gate.set()
    inner.background_gate.set()
    coordinator = PgCoordinator("host=127.0.0.1 port=1 dbname=x", None, concurrency=1)
    adapter = PriorityLLMAdapter(
        inner,
        background_concurrency=1,
        background_delay_seconds=0,
        background_quiet_seconds=0,
        coordinator=coordinator,
    )
    async with asyncio.timeout(3):
        await adapter.start()
        await asyncio.sleep(0.1)
        await adapter.generate_follow_up(FOLLOW_UP)
        await adapter.evaluate_answer(EVALUATION)
        await adapter.aclose()
    down = [r for r in caplog.records if "공유 연결 끊김" in r.getMessage()]
    assert {r.gateConnection for r in down} == {"command", "listener"}

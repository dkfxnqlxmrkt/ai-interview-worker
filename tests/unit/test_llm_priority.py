"""PriorityLLMAdapter: 꼬리질문 우선 게이트.

가짜 시계(`FakeTime`)를 주입한다. `sleep`은 테스트가 `advance()`로 시간을 옮길 때까지 깨지 않는다.
"""

import asyncio
import logging

import pytest

from app.core.config import Settings
from app.core.enums import Experience, Occupation, QuestionType
from app.llm.base import (
    AnswerEvaluation,
    AnswerEvaluationRequest,
    FollowUpQuestion,
    FollowUpRequest,
    LLMTimeoutError,
    ReportItem,
    ReportRequest,
    ReportResult,
)
from app.llm.factory import create_llm_adapter, warm_up_llm_adapter, wrap_with_priority
from app.llm.fake import FakeLLMAdapter
from app.llm.priority import DEFAULT_BACKGROUND_MAX_WAIT_SECONDS, PriorityLLMAdapter

FOLLOW_UP = FollowUpRequest(
    occupation=Occupation.ICT,
    experience=Experience.NEW,
    main_question="최근 프로젝트에서 맡은 역할은 무엇입니까?",
    answer="백엔드 API를 설계했습니다.",
)
EVALUATION = AnswerEvaluationRequest(
    occupation=Occupation.ICT,
    experience=Experience.NEW,
    question_text="최근 프로젝트에서 맡은 역할은 무엇입니까?",
    answer_text="백엔드 API를 설계했습니다.",
)
REPORT = ReportRequest(
    occupation=Occupation.ICT,
    experience=Experience.NEW,
    items=[
        ReportItem(
            step=1,
            question_type=QuestionType.MAIN,
            question_text="질문",
            answer_text="답변",
            score=70,
            feedback="좋습니다.",
        )
    ],
)


class FakeTime:
    def __init__(self) -> None:
        self.now = 0.0
        self._sleepers: list[tuple[float, asyncio.Future[None]]] = []

    def clock(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._sleepers.append((self.now + seconds, future))
        await future

    async def advance(self, seconds: float) -> None:
        self.now += seconds
        for wake_at, future in list(self._sleepers):
            if wake_at <= self.now and not future.done():
                future.set_result(None)
        self._sleepers = [(w, f) for w, f in self._sleepers if not f.done()]
        await settle()


async def settle() -> None:
    for _ in range(20):
        await asyncio.sleep(0)


class GatedLLM(FakeLLMAdapter):
    """호출 시작을 기록하고, 해당 gate가 열릴 때까지 끝나지 않는 가짜."""

    def __init__(self) -> None:
        super().__init__()
        self.started: list[str] = []
        self.follow_up_gate = asyncio.Event()
        self.background_gate = asyncio.Event()
        self.background_gate.set()

    async def generate_follow_up(self, request: FollowUpRequest) -> FollowUpQuestion:
        self.started.append("follow_up")
        await self.follow_up_gate.wait()
        return await super().generate_follow_up(request)

    async def evaluate_answer(self, request: AnswerEvaluationRequest) -> AnswerEvaluation:
        self.started.append("evaluate")
        await self.background_gate.wait()
        return await super().evaluate_answer(request)

    async def generate_report(self, request: ReportRequest) -> ReportResult:
        self.started.append("report")
        await self.background_gate.wait()
        return await super().generate_report(request)


def make(inner, time_: FakeTime, *, concurrency=1, delay=3.0, quiet=5.0, **kwargs):
    return PriorityLLMAdapter(
        inner,
        background_concurrency=concurrency,
        background_delay_seconds=delay,
        background_quiet_seconds=quiet,
        clock=time_.clock,
        sleep=time_.sleep,
        **kwargs,
    )


async def test_report_waits_for_delay():
    time_ = FakeTime()
    inner = GatedLLM()
    adapter = make(inner, time_)

    task = asyncio.create_task(adapter.generate_report(REPORT))
    await settle()
    assert inner.started == []

    await time_.advance(2.9)
    assert inner.started == []

    await time_.advance(0.1)
    assert inner.started == ["report"]
    assert isinstance(await task, ReportResult)


async def test_evaluation_skips_delay_but_waits_quiet():
    """고정 delay는 리포트에만 있다. 채점은 자리와 꼬리질문 종료 뒤 quiet만 기다린다."""
    time_ = FakeTime()
    inner = GatedLLM()
    inner.follow_up_gate.set()
    adapter = make(inner, time_, delay=3.0, quiet=1.0)

    await adapter.evaluate_answer(EVALUATION)  # 시간이 흐르지 않아도 끝난다
    await adapter.generate_follow_up(FOLLOW_UP)
    task = asyncio.create_task(adapter.evaluate_answer(EVALUATION))
    await settle()
    assert inner.started == ["evaluate", "follow_up"]
    await time_.advance(1)
    assert inner.started == ["evaluate", "follow_up", "evaluate"]
    await task


async def test_background_without_delay_and_no_interactive_starts_immediately():
    time_ = FakeTime()
    inner = GatedLLM()
    adapter = make(inner, time_, delay=0, quiet=0)

    async with asyncio.timeout(1):
        await adapter.generate_report(REPORT)
    assert len(inner.report_requests) == 1


async def test_background_does_not_start_while_interactive_in_flight_then_waits_quiet():
    time_ = FakeTime()
    inner = GatedLLM()
    adapter = make(inner, time_)

    follow_up = asyncio.create_task(adapter.generate_follow_up(FOLLOW_UP))
    background = asyncio.create_task(adapter.generate_report(REPORT))
    await settle()
    assert inner.started == ["follow_up"]
    assert adapter.interactive_in_flight == 1

    await time_.advance(10)  # delay는 지났지만 꼬리질문이 진행 중
    assert inner.started == ["follow_up"]

    inner.follow_up_gate.set()  # t=10에 꼬리질문 종료
    await follow_up
    await settle()
    assert adapter.interactive_in_flight == 0
    assert inner.started == ["follow_up"]

    await time_.advance(4.9)
    assert inner.started == ["follow_up"]
    await time_.advance(0.1)  # 종료 후 quiet 5s 경과
    assert inner.started == ["follow_up", "report"]
    await background


async def test_interactive_during_quiet_resets_wait():
    time_ = FakeTime()
    inner = GatedLLM()
    inner.follow_up_gate.set()
    adapter = make(inner, time_, delay=0)

    await adapter.generate_follow_up(FOLLOW_UP)  # t=0 종료
    background = asyncio.create_task(adapter.evaluate_answer(EVALUATION))
    await time_.advance(4)
    await adapter.generate_follow_up(FOLLOW_UP)  # t=4 종료 → quiet는 t=9까지
    await settle()
    await time_.advance(4)  # t=8
    assert inner.started == ["follow_up", "follow_up"]
    await time_.advance(1)  # t=9
    assert inner.started[-1] == "evaluate"
    await background


async def test_interactive_is_called_immediately_while_background_running():
    time_ = FakeTime()
    inner = GatedLLM()
    inner.background_gate.clear()
    inner.follow_up_gate.set()
    adapter = make(inner, time_, delay=0, quiet=0)

    background = asyncio.create_task(adapter.evaluate_answer(EVALUATION))
    await settle()
    assert inner.started == ["evaluate"]

    result = await adapter.generate_follow_up(FOLLOW_UP)  # 대기 없이 inner 호출
    assert isinstance(result, FollowUpQuestion)
    assert inner.started == ["evaluate", "follow_up"]

    inner.background_gate.set()
    await background


async def test_background_calls_are_serialized_with_concurrency_one():
    time_ = FakeTime()
    inner = GatedLLM()
    inner.background_gate.clear()
    adapter = make(inner, time_, delay=1.0, quiet=0)

    first = asyncio.create_task(adapter.generate_report(REPORT))
    second = asyncio.create_task(adapter.generate_report(REPORT))
    await settle()
    await time_.advance(1)
    assert inner.started == ["report"]

    await time_.advance(10)  # 첫 번째가 끝나지 않았으므로 두 번째는 세마포어에서 대기
    assert inner.started == ["report"]

    inner.background_gate.set()
    await first
    await settle()
    assert inner.started == ["report"]  # 두 번째도 세마포어 획득 후 delay를 기다린다
    await time_.advance(1)
    assert inner.started == ["report", "report"]
    await second


async def test_background_concurrency_two_runs_in_parallel():
    time_ = FakeTime()
    inner = GatedLLM()
    inner.background_gate.clear()
    adapter = make(inner, time_, concurrency=2, delay=0, quiet=0)

    tasks = [asyncio.create_task(adapter.evaluate_answer(EVALUATION)) for _ in range(3)]
    await settle()
    assert inner.started == ["evaluate", "evaluate"]
    inner.background_gate.set()
    await asyncio.gather(*tasks)
    assert inner.started == ["evaluate"] * 3


async def test_starvation_cap_lets_background_proceed(caplog):
    time_ = FakeTime()
    inner = GatedLLM()
    adapter = make(inner, time_, background_max_wait_seconds=20.0)

    follow_up = asyncio.create_task(adapter.generate_follow_up(FOLLOW_UP))  # 끝나지 않음
    background = asyncio.create_task(adapter.generate_report(REPORT))
    await settle()
    await time_.advance(19.9)
    assert inner.started == ["follow_up"]

    with caplog.at_level(logging.INFO, logger="app.llm.priority"):
        await time_.advance(0.1)
        assert inner.started == ["follow_up", "report"]
        await background

    record = caplog.records[-1]
    assert record.levelno == logging.WARNING
    assert record.llmOperation == "generate_report"
    assert record.llmQueueWaitMs == 20000

    inner.follow_up_gate.set()
    await follow_up


def test_default_starvation_cap():
    adapter = PriorityLLMAdapter(
        FakeLLMAdapter(),
        background_concurrency=1,
        background_delay_seconds=3,
        background_quiet_seconds=5,
    )
    assert adapter._background_max_wait_seconds == DEFAULT_BACKGROUND_MAX_WAIT_SECONDS == 60.0


async def test_background_log_has_wait_and_operation_only(caplog):
    time_ = FakeTime()
    adapter = make(GatedLLM(), time_, delay=3.0)

    with caplog.at_level(logging.INFO, logger="app.llm.priority"):
        task = asyncio.create_task(adapter.generate_report(REPORT))
        await settle()
        await time_.advance(3)
        await task

    record = caplog.records[-1]
    assert record.levelno == logging.INFO
    assert record.llmOperation == "generate_report"
    assert record.llmQueueWaitMs == 3000
    assert "질문" not in record.getMessage()


async def test_interactive_error_restores_count_and_wakes_background():
    time_ = FakeTime()
    inner = FakeLLMAdapter()
    adapter = make(inner, time_, delay=0, quiet=0)
    inner.fail_next(LLMTimeoutError("t"))

    with pytest.raises(LLMTimeoutError):
        await adapter.generate_follow_up(FOLLOW_UP)
    assert adapter.interactive_in_flight == 0
    assert isinstance(await adapter.evaluate_answer(EVALUATION), AnswerEvaluation)


async def test_background_error_releases_semaphore():
    time_ = FakeTime()
    inner = FakeLLMAdapter()
    adapter = make(inner, time_, delay=0, quiet=0)
    inner.fail_next(LLMTimeoutError("t"))

    with pytest.raises(LLMTimeoutError):
        await adapter.evaluate_answer(EVALUATION)
    # 세마포어가 반환되지 않았다면 여기서 영원히 막힌다
    async with asyncio.timeout(1):
        assert isinstance(await adapter.evaluate_answer(EVALUATION), AnswerEvaluation)


async def test_cancel_interactive_restores_count():
    time_ = FakeTime()
    inner = GatedLLM()
    adapter = make(inner, time_, delay=0)

    follow_up = asyncio.create_task(adapter.generate_follow_up(FOLLOW_UP))
    await settle()
    assert adapter.interactive_in_flight == 1
    follow_up.cancel()
    with pytest.raises(asyncio.CancelledError):
        await follow_up
    assert adapter.interactive_in_flight == 0


async def test_cancel_waiting_background_releases_semaphore():
    time_ = FakeTime()
    inner = GatedLLM()
    adapter = make(inner, time_, delay=3.0, quiet=0)

    waiting = asyncio.create_task(adapter.generate_report(REPORT))
    await settle()
    waiting.cancel()  # delay 대기 중 취소
    with pytest.raises(asyncio.CancelledError):
        await waiting

    second = asyncio.create_task(adapter.generate_report(REPORT))
    await settle()
    await time_.advance(3)
    assert inner.started == ["report"]
    await second


async def test_cancel_running_background_releases_semaphore():
    time_ = FakeTime()
    inner = GatedLLM()
    inner.background_gate.clear()
    adapter = make(inner, time_, delay=0, quiet=0)

    running = asyncio.create_task(adapter.evaluate_answer(EVALUATION))
    await settle()
    running.cancel()
    with pytest.raises(asyncio.CancelledError):
        await running

    inner.background_gate.set()
    async with asyncio.timeout(1):
        await adapter.evaluate_answer(EVALUATION)


async def test_aclose_and_warm_up_are_delegated():
    class Warmable(FakeLLMAdapter):
        def __init__(self) -> None:
            super().__init__()
            self.warmed = 0

        async def warm_up(self) -> bool:
            self.warmed += 1
            return True

    inner = Warmable()
    adapter = make(inner, FakeTime())
    await warm_up_llm_adapter(adapter)
    assert inner.warmed == 1
    await adapter.aclose()
    assert inner.closed

    plain = make(FakeLLMAdapter(), FakeTime())
    assert not hasattr(plain, "warm_up")
    await warm_up_llm_adapter(plain)  # 예외 없이 건너뛴다


async def test_real_sleep_short_delay():
    """실제 시계·sleep 기본값으로도 동작한다."""
    adapter = PriorityLLMAdapter(
        FakeLLMAdapter(),
        background_concurrency=1,
        background_delay_seconds=0.02,
        background_quiet_seconds=0.05,
    )
    await adapter.generate_follow_up(FOLLOW_UP)
    loop = asyncio.get_running_loop()
    started = loop.time()
    await adapter.generate_report(REPORT)
    assert loop.time() - started >= 0.04


async def test_wrap_with_priority_uses_settings():
    settings = Settings(
        llm_provider="ollama",
        llm_background_concurrency=2,
        llm_background_delay_seconds=1.5,
        llm_background_quiet_seconds=4.0,
    )
    inner = create_llm_adapter(settings)
    wrapped = wrap_with_priority(inner, settings)
    assert wrapped.inner is inner
    assert wrapped._background_delay_seconds == 1.5
    assert wrapped._background_quiet_seconds == 4.0
    assert wrapped._coordinator._local.concurrency == 2
    assert callable(wrapped.warm_up)
    await wrapped.aclose()


def test_wrap_with_priority_fake_provider_has_no_delay():
    settings = Settings(llm_provider="fake")
    wrapped = wrap_with_priority(create_llm_adapter(settings), settings)
    assert isinstance(wrapped.inner, FakeLLMAdapter)
    assert wrapped._background_delay_seconds == 0
    assert wrapped._background_quiet_seconds == 0

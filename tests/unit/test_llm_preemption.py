"""AIS-51 꼬리질문 선점: 꼬리질문이 시작되면 실행 중인 채점·리포트 LLM 호출을 취소·재실행한다.

가짜 단조 시계(`FakeTime`)를 주입한다. 실제 sleep 없음.
"""

import asyncio
import logging

import pytest

from app.consumers.retry import RetryPolicy
from app.core.config import Settings
from app.core.deadline import (
    bind_processing_deadline,
    get_processing_deadline,
)
from app.llm.base import (
    AnswerEvaluation,
    AnswerEvaluationRequest,
    LLMError,
    ReportRequest,
    ReportResult,
)
from app.llm.factory import create_llm_adapter, wrap_with_priority
from app.llm.fake import FakeLLMAdapter
from app.llm.priority import DEFAULT_MAX_PREEMPTIONS, PriorityLLMAdapter
from tests.unit.test_consumers_flow import (
    FakeClock,
    FakeProducer,
    FakeReportHandler,
    Record,
    report_processor,
    report_value,
)
from tests.unit.test_llm_priority import EVALUATION, FOLLOW_UP, REPORT, FakeTime, GatedLLM, settle


class PreemptibleLLM(GatedLLM):
    """GatedLLM + 취소 기록. 채점·리포트는 background_gate가 열릴 때까지 끝나지 않는다."""

    def __init__(self) -> None:
        super().__init__()
        self.background_gate.clear()
        self.cancelled: list[str] = []
        self.finished: list[str] = []

    async def evaluate_answer(self, request: AnswerEvaluationRequest) -> AnswerEvaluation:
        return await self._background("evaluate", super().evaluate_answer(request))

    async def generate_report(self, request: ReportRequest) -> ReportResult:
        self.started.append("report")
        await self._background("report", self._report(request))
        return await super().generate_report(request)

    async def _report(self, request: ReportRequest) -> None:
        await self.background_gate.wait()

    async def _background(self, name: str, coro):
        try:
            result = await coro
        except asyncio.CancelledError:
            self.cancelled.append(name)
            raise
        self.finished.append(name)
        return result


def make(inner, time_: FakeTime, *, delay=0.0, quiet=5.0, **kwargs) -> PriorityLLMAdapter:
    return PriorityLLMAdapter(
        inner,
        background_concurrency=kwargs.pop("concurrency", 1),
        background_delay_seconds=delay,
        background_quiet_seconds=quiet,
        clock=time_.clock,
        sleep=time_.sleep,
        **kwargs,
    )


async def follow_up_round(adapter: PriorityLLMAdapter, inner: PreemptibleLLM, time_: FakeTime):
    """꼬리질문 1건을 끝까지 처리한다(시작 → 종료). quiet는 지나지 않은 상태로 돌아온다."""
    inner.follow_up_gate.clear()
    follow_up = asyncio.create_task(adapter.generate_follow_up(FOLLOW_UP))
    await settle()
    inner.follow_up_gate.set()
    await follow_up
    await settle()


async def test_follow_up_preempts_running_evaluation_and_evaluation_reruns(caplog):
    time_ = FakeTime()
    inner = PreemptibleLLM()
    adapter = make(inner, time_)

    background = asyncio.create_task(adapter.evaluate_answer(EVALUATION))
    await settle()
    assert inner.started == ["evaluate"]
    await time_.advance(7)  # 채점이 7초 진행됨

    with caplog.at_level(logging.INFO, logger="app.llm.priority"):
        follow_up = asyncio.create_task(adapter.generate_follow_up(FOLLOW_UP))
        await settle()
        # 실행 중이던 채점이 취소되고 꼬리질문이 바로 시작된다
        assert inner.cancelled == ["evaluate"]
        assert inner.started == ["evaluate", "follow_up"]
        assert not background.done()  # 호출자는 예외를 받지 않고 계속 기다린다
        assert adapter.background_running == 0

        inner.follow_up_gate.set()
        await follow_up  # 꼬리질문이 먼저 끝난다
        await settle()
        assert inner.started == ["evaluate", "follow_up"]  # quiet 동안 재실행하지 않는다

        await time_.advance(5)  # quiet 경과 → 같은 요청을 처음부터 다시 실행
        assert inner.started == ["evaluate", "follow_up", "evaluate"]
        inner.background_gate.set()
        result = await background

    assert isinstance(result, AnswerEvaluation)
    assert inner.finished == ["evaluate"]
    assert inner.evaluation_requests == [EVALUATION]  # 성공한 실행만 결과를 낸다

    preempted = [r for r in caplog.records if hasattr(r, "llmDiscardedMs")]
    assert len(preempted) == 1
    record = preempted[0]
    assert record.levelno == logging.INFO
    assert record.llmOperation == "evaluate_answer"
    assert record.llmPreemptCount == 1
    assert record.llmDiscardedMs == 7000
    assert "백엔드" not in record.getMessage()  # 답변 원문 없음
    assert all(r.levelno < logging.WARNING for r in caplog.records)


async def test_report_preempted_multiple_times_still_returns_result(caplog):
    time_ = FakeTime()
    inner = PreemptibleLLM()
    adapter = make(inner, time_, max_preemptions=5)

    report = asyncio.create_task(adapter.generate_report(REPORT))
    await settle()
    with caplog.at_level(logging.INFO, logger="app.llm.priority"):
        for _ in range(3):
            assert inner.started[-1] == "report"
            await follow_up_round(adapter, inner, time_)
            await time_.advance(5)  # quiet 뒤 재실행
        assert inner.cancelled == ["report"] * 3
        inner.background_gate.set()
        result = await report

    assert isinstance(result, ReportResult)
    counts = [r.llmPreemptCount for r in caplog.records if hasattr(r, "llmDiscardedMs")]
    assert counts == [1, 2, 3]  # 해당 호출 누적
    # 재실행 시작 로그에도 누적 선점 횟수가 붙는다
    starts = [r for r in caplog.records if r.getMessage() == "LLM 백그라운드 호출 시작"]
    assert [getattr(r, "llmPreemptCount", 0) for r in starts] == [0, 1, 2, 3]
    # 시도별 대기 시간: 재실행은 선점된 실행이 끝난 뒤 quiet 5s만 (버린 실행 시간 미포함)
    assert [r.llmQueueWaitMs for r in starts] == [0, 5000, 5000, 5000]


async def test_rerun_skips_fixed_delay_but_waits_quiet():
    time_ = FakeTime()
    inner = PreemptibleLLM()
    adapter = make(inner, time_, delay=3.0, quiet=5.0)

    report = asyncio.create_task(adapter.generate_report(REPORT))
    await settle()
    await time_.advance(3)  # 첫 시도는 delay를 기다린다
    assert inner.started == ["report"]

    await follow_up_round(adapter, inner, time_)
    await time_.advance(4.9)
    assert inner.started == ["report", "follow_up"]
    await time_.advance(0.1)  # quiet만 기다리고 delay는 다시 적용하지 않는다
    assert inner.started == ["report", "follow_up", "report"]
    inner.background_gate.set()
    await report


async def test_outer_cancel_propagates_and_cleans_up_inner_task():
    time_ = FakeTime()
    inner = PreemptibleLLM()
    adapter = make(inner, time_)
    before = asyncio.all_tasks()  # 루프를 공유하는 다른 테스트의 Task는 제외한다

    background = asyncio.create_task(adapter.evaluate_answer(EVALUATION))
    await settle()
    assert adapter.background_running == 1

    background.cancel()  # Consumer 종료·처리 예산 초과
    with pytest.raises(asyncio.CancelledError):
        await background
    assert inner.cancelled == ["evaluate"]  # inner도 취소됐다
    assert adapter.background_running == 0
    leftover = [t for t in asyncio.all_tasks() - before if not t.done()]
    assert leftover == []

    # 세마포어도 반환됐다
    inner.background_gate.set()
    async with asyncio.timeout(1):
        await adapter.evaluate_answer(EVALUATION)


async def test_outer_timeout_is_reported_as_timeout_not_swallowed():
    """처리 예산(asyncio.timeout)이 선점 루프에 삼켜지지 않고 TimeoutError가 된다."""
    inner = PreemptibleLLM()
    adapter = PriorityLLMAdapter(
        inner, background_concurrency=1, background_delay_seconds=0, background_quiet_seconds=0
    )
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.05):
            await adapter.evaluate_answer(EVALUATION)
    assert inner.cancelled == ["evaluate"]
    assert adapter.background_running == 0


async def test_outer_cancel_while_waiting_after_preemption():
    time_ = FakeTime()
    inner = PreemptibleLLM()
    adapter = make(inner, time_)

    background = asyncio.create_task(adapter.evaluate_answer(EVALUATION))
    await settle()
    await follow_up_round(adapter, inner, time_)  # 선점 → quiet 대기 중
    background.cancel()
    with pytest.raises(asyncio.CancelledError):
        await background
    assert adapter.background_running == 0


async def test_follow_ups_do_not_cancel_each_other():
    time_ = FakeTime()
    inner = PreemptibleLLM()
    adapter = make(inner, time_)

    first = asyncio.create_task(adapter.generate_follow_up(FOLLOW_UP))
    second = asyncio.create_task(adapter.generate_follow_up(FOLLOW_UP))
    await settle()
    assert inner.started == ["follow_up", "follow_up"]
    assert adapter.interactive_in_flight == 2
    inner.follow_up_gate.set()
    results = await asyncio.gather(first, second)
    assert len(results) == 2


async def test_preemption_with_concurrency_one_keeps_single_background():
    """선점된 호출은 세마포어를 쥔 채 다시 기다리므로 대기 중인 다른 채점이 끼어들지 않는다."""
    time_ = FakeTime()
    inner = PreemptibleLLM()
    adapter = make(inner, time_)

    first = asyncio.create_task(adapter.evaluate_answer(EVALUATION))
    second = asyncio.create_task(adapter.generate_report(REPORT))
    await settle()
    assert inner.started == ["evaluate"]

    await follow_up_round(adapter, inner, time_)
    await time_.advance(5)
    assert inner.started == ["evaluate", "follow_up", "evaluate"]  # report가 아니라 같은 채점
    assert adapter.background_running == 1

    inner.background_gate.set()
    await first
    await second
    assert inner.started[-1] == "report"


async def test_max_preemptions_then_runs_to_completion(caplog):
    time_ = FakeTime()
    inner = PreemptibleLLM()
    adapter = make(inner, time_, max_preemptions=1)

    background = asyncio.create_task(adapter.evaluate_answer(EVALUATION))
    await settle()
    await follow_up_round(adapter, inner, time_)  # 1회 선점
    await time_.advance(5)
    assert inner.cancelled == ["evaluate"]

    with caplog.at_level(logging.INFO, logger="app.llm.priority"):
        follow_up = asyncio.create_task(adapter.generate_follow_up(FOLLOW_UP))
        another = asyncio.create_task(adapter.generate_follow_up(FOLLOW_UP))
        await settle()
    assert inner.cancelled == ["evaluate"]  # 상한 도달: 더 취소하지 않는다
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1  # 꼬리질문마다 반복하지 않고 실행당 1회
    assert warnings[0].llmMaxPreemptions == 1
    assert warnings[0].llmOperation == "evaluate_answer"

    inner.background_gate.set()
    assert isinstance(await background, AnswerEvaluation)
    inner.follow_up_gate.set()
    await follow_up
    await another


async def test_zero_max_preemptions_disables_preemption(caplog):
    time_ = FakeTime()
    inner = PreemptibleLLM()
    adapter = make(inner, time_, max_preemptions=0)

    background = asyncio.create_task(adapter.evaluate_answer(EVALUATION))
    await settle()
    with caplog.at_level(logging.INFO, logger="app.llm.priority"):
        await follow_up_round(adapter, inner, time_)
    assert inner.cancelled == []
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]
    inner.background_gate.set()
    await background
    assert inner.started == ["evaluate", "follow_up"]


async def test_background_error_after_preemption_is_raised_once():
    """재실행이 실패하면 그 실패(LLMError)만 호출자에게 간다. 선점은 실패로 세지 않는다."""
    time_ = FakeTime()
    inner = PreemptibleLLM()
    adapter = make(inner, time_)

    background = asyncio.create_task(adapter.evaluate_answer(EVALUATION))
    await settle()
    await follow_up_round(adapter, inner, time_)
    inner.fail_next(LLMError("재실행 실패"))
    inner.background_gate.set()
    await time_.advance(5)
    with pytest.raises(LLMError):
        await background


def test_settings_and_factory():
    assert Settings().llm_background_max_preemptions == DEFAULT_MAX_PREEMPTIONS == 3
    settings = Settings(llm_provider="ollama", llm_background_max_preemptions=2)
    assert wrap_with_priority(create_llm_adapter(settings), settings)._max_preemptions == 2
    fake = Settings(llm_provider="fake")
    assert wrap_with_priority(create_llm_adapter(fake), fake)._max_preemptions == 0


# --- 처리 예산(데드라인) 기반 선점 -------------------------------------------------------


def test_rerun_cost_is_worst_case_sum():
    """재실행 비용 상한 = 꼬리질문 타임아웃 + quiet + 차례 대기 상한 + 작업 타임아웃."""
    adapter = PriorityLLMAdapter(
        PreemptibleLLM(),
        background_concurrency=1,
        background_delay_seconds=3,
        background_quiet_seconds=5,
    )
    assert adapter._rerun_cost_seconds("evaluate_answer") == 11 + 5 + 60 + 60
    assert adapter._rerun_cost_seconds("generate_report") == 11 + 5 + 60 + 120

    settings = Settings(
        llm_provider="ollama",
        llm_timeout_seconds=9,
        llm_evaluation_timeout_seconds=40,
        llm_report_timeout_seconds=100,
        llm_background_quiet_seconds=4,
    )
    wrapped = wrap_with_priority(create_llm_adapter(settings), settings)
    assert wrapped._rerun_cost_seconds("evaluate_answer") == 9 + 4 + 60 + 40
    assert wrapped._rerun_cost_seconds("generate_report") == 9 + 4 + 60 + 100


async def start_with_deadline(adapter, remaining: float, time_: FakeTime, coro_factory):
    """처리 데드라인(now + remaining)을 바인딩한 컨텍스트에서 background 호출을 시작한다."""
    with bind_processing_deadline(time_.now + remaining):
        task = asyncio.create_task(coro_factory())
    await settle()
    return task


async def test_run_with_enough_budget_is_preempted():
    time_ = FakeTime()
    inner = PreemptibleLLM()
    adapter = make(inner, time_)

    report = await start_with_deadline(adapter, 196, time_, lambda: adapter.generate_report(REPORT))
    await follow_up_round(adapter, inner, time_)
    assert inner.cancelled == ["report"]  # 남은 예산 196s >= 재실행 비용 196s
    await time_.advance(5)
    inner.background_gate.set()
    assert isinstance(await report, ReportResult)


async def test_run_near_deadline_is_not_preempted_and_logs_once(caplog):
    time_ = FakeTime()
    inner = PreemptibleLLM()
    adapter = make(inner, time_)

    evaluation = await start_with_deadline(
        adapter, 200, time_, lambda: adapter.evaluate_answer(EVALUATION)
    )
    await time_.advance(70)  # 남은 예산 130s < 채점 재실행 비용 136s
    with caplog.at_level(logging.INFO, logger="app.llm.priority"):
        await follow_up_round(adapter, inner, time_)
        await follow_up_round(adapter, inner, time_)
    assert inner.cancelled == []  # 끝까지 실행한다
    skipped = [r for r in caplog.records if hasattr(r, "llmRemainingBudgetMs")]
    assert len(skipped) == 1  # 실행당 1회
    assert skipped[0].levelno == logging.INFO
    assert skipped[0].llmOperation == "evaluate_answer"
    assert skipped[0].llmRemainingBudgetMs == 130000
    assert skipped[0].llmRerunCostMs == 136000
    inner.background_gate.set()
    assert isinstance(await evaluation, AnswerEvaluation)


class TimedLLM(PreemptibleLLM):
    """채점·리포트·꼬리질문이 가상 시계로 정해진 시간만큼 걸리는 가짜(최악 = 각 타임아웃)."""

    def __init__(self, time_: FakeTime, *, evaluate=60.0, report=120.0, follow_up=11.0) -> None:
        super().__init__()
        self.time = time_
        self.durations = {"evaluate": evaluate, "report": report, "follow_up": follow_up}
        self.background_gate.set()
        self.follow_up_gate.set()

    async def evaluate_answer(self, request):
        self.started.append("evaluate")
        await self._background("evaluate", self.time.sleep(self.durations["evaluate"]))
        return await FakeLLMAdapter.evaluate_answer(self, request)

    async def generate_report(self, request):
        self.started.append("report")
        await self._background("report", self.time.sleep(self.durations["report"]))
        return await FakeLLMAdapter.generate_report(self, request)

    async def generate_follow_up(self, request):
        self.started.append("follow_up")
        await self.time.sleep(self.durations["follow_up"])
        return await FakeLLMAdapter.generate_follow_up(self, request)


async def run_against_follow_up_storm(adapter, time_: FakeTime, work, limit: int = 2000):
    """background가 실행 중이고 꼬리질문이 없으면 곧바로 꼬리질문을 보낸다(최악의 연속 꼬리질문).

    `work`가 끝난 시각(가상 시계)을 반환한다.
    """
    follow_ups = []
    for _ in range(limit):
        if work.done():
            break
        if adapter.background_running and adapter.interactive_in_flight == 0:
            follow_ups.append(asyncio.create_task(adapter.generate_follow_up(FOLLOW_UP)))
            await settle()
        await time_.advance(1)
    assert work.done()
    finished_at = time_.now
    for task in follow_ups:
        task.cancel()
    await asyncio.gather(*follow_ups, return_exceptions=True)
    return finished_at


BUDGET = 480.0


async def test_deadline_check_bounds_single_call_even_without_count_cap(caplog):
    """횟수 상한을 사실상 없애도 데드라인 검사만으로 선점된 호출이 예산 안에 끝난다."""
    time_ = FakeTime()
    inner = TimedLLM(time_)
    adapter = make(inner, time_, delay=3.0, quiet=5.0, max_preemptions=1000)

    with bind_processing_deadline(time_.now + BUDGET):
        work = asyncio.create_task(adapter.generate_report(REPORT))
    with caplog.at_level(logging.INFO, logger="app.llm.priority"):
        finished_at = await run_against_follow_up_storm(adapter, time_, work)

    assert finished_at <= BUDGET
    assert len(inner.cancelled) > 3  # 횟수 상한이 아니라 데드라인이 선점을 멈췄다
    assert len([r for r in caplog.records if hasattr(r, "llmRemainingBudgetMs")]) == 1


async def test_without_deadline_only_count_cap_applies():
    time_ = FakeTime()
    inner = PreemptibleLLM()
    adapter = make(inner, time_, max_preemptions=2)
    assert get_processing_deadline() is None

    background = asyncio.create_task(adapter.evaluate_answer(EVALUATION))
    await settle()
    for _ in range(3):
        await follow_up_round(adapter, inner, time_)
        await time_.advance(5)
    assert inner.cancelled == ["evaluate", "evaluate"]
    inner.background_gate.set()
    await background


# --- MessageProcessor가 처리 데드라인을 바인딩한다 -----------------------------------------


class DeadlineRecordingHandler(FakeReportHandler):
    def __init__(self, events: list) -> None:
        super().__init__(events)
        self.deadlines: list[float | None] = []

    async def handle(self, envelope):
        self.deadlines.append(get_processing_deadline())
        return await super().handle(envelope)


async def test_processor_binds_processing_deadline_and_restores():
    events: list = []
    handler = DeadlineRecordingHandler(events)
    clock = FakeClock()
    clock.now = 100.0
    processor = report_processor(
        handler,
        FakeProducer(events),
        sleep=clock.sleep,
        clock=clock,
        budget_seconds=BUDGET,
        policy=RetryPolicy(),
    )
    await processor.process(Record(report_value()))
    assert handler.deadlines == [100.0 + BUDGET]  # 첫 시도 시작 + 예산
    assert get_processing_deadline() is None


async def test_processor_without_budget_binds_no_deadline():
    events: list = []
    handler = DeadlineRecordingHandler(events)
    await report_processor(handler, FakeProducer(events)).process(Record(report_value()))
    assert handler.deadlines == [None]

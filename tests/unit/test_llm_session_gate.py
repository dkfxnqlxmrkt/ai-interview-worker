"""AIS-49 세션 단위 채점 대기: answer.submitted 채점은 그 세션의 다음 질문 응답을 기다린다.

판정은 문항 순번(응답이 끝난 nextStep > 답변 step)이다. 가짜 단조 시계(`FakeTime`)를 주입한다.
실제 sleep 없음.
"""

import asyncio
import logging
import uuid
from decimal import Decimal

from httpx import ASGITransport, AsyncClient

from app.api.deps import get_question_service, get_session_gate
from app.api.questions import get_request_deadline_seconds
from app.consumers.events import AnswerSubmittedPayload, InterviewCompletedPayload
from app.core.config import Settings
from app.db.interview_repository import QaLogForScoring
from app.llm.factory import create_llm_adapter, wrap_with_priority
from app.llm.priority import DEFAULT_SESSION_WAIT_SECONDS, PriorityLLMAdapter, SessionWaitResult
from app.main import create_app
from app.scoring.answer_service import AnswerScoringService
from app.scoring.report_service import ReportService
from app.scoring.results import Outcome
from tests.fakes import FakeRepository
from tests.unit.test_llm_priority import EVALUATION, FOLLOW_UP, REPORT, FakeTime, GatedLLM, settle

SESSION = 1024
OTHER_SESSION = 2048
STEP = 1  # 답변한 문항 순번. 다음 질문 요청의 nextStep은 STEP + 1


def make_gate(inner, time_: FakeTime, *, delay=3.0, quiet=5.0, session_wait=30.0, **kwargs):
    return PriorityLLMAdapter(
        inner,
        background_concurrency=1,
        background_delay_seconds=delay,
        background_quiet_seconds=quiet,
        session_wait_seconds=session_wait,
        clock=time_.clock,
        sleep=time_.sleep,
        **kwargs,
    )


async def answer_path(adapter: PriorityLLMAdapter, answered_step=STEP, session_id=SESSION):
    """answer_service의 LLM 호출 부분과 같은 순서."""
    result = await adapter.wait_for_next_question(session_id, answered_step)
    await adapter.evaluate_answer_after_session_wait(EVALUATION)
    return result


# --- 다음 질문 요청이 delay보다 늦게 와도 꼬리질문이 먼저 ----------------------------


async def test_follow_up_requested_after_delay_still_runs_before_scoring():
    time_ = FakeTime()
    inner = GatedLLM()
    adapter = make_gate(inner, time_)

    scoring = asyncio.create_task(answer_path(adapter))
    await settle()
    await time_.advance(15)  # delay(3s)는 한참 지났지만 다음 질문이 아직 오지 않았다
    assert inner.started == []

    follow_up = asyncio.create_task(adapter.generate_follow_up(FOLLOW_UP))  # t=15 /next
    await settle()
    assert inner.started == ["follow_up"]

    await time_.advance(7)
    inner.follow_up_gate.set()
    await follow_up
    adapter.note_question_served(SESSION, STEP + 1)  # 라우터 finally, t=22
    await settle()
    assert inner.started == ["follow_up"]  # quiet 5s 대기

    await time_.advance(5)
    assert inner.started == ["follow_up", "evaluate"]
    assert await scoring == SessionWaitResult.SERVED


async def test_next_question_served_before_consumption_does_not_wait(caplog):
    time_ = FakeTime()
    inner = GatedLLM()
    adapter = make_gate(inner, time_, quiet=0)

    # 본질문 /next(nextStep=STEP+1)가 이벤트 소비보다 먼저 끝났다
    adapter.note_question_served(SESSION, STEP + 1)
    await time_.advance(1)

    with caplog.at_level(logging.INFO, logger="app.llm.priority"):
        scoring = asyncio.create_task(answer_path(adapter))
        await settle()
        # 세션 대기도 고정 delay(3s)도 없이 바로 시작한다
        assert inner.started == ["evaluate"]
        assert await scoring == SessionWaitResult.SERVED

    waited = [r for r in caplog.records if r.getMessage() == "LLM 세션 대기 종료"]
    assert len(waited) == 1
    assert waited[0].sessionId == SESSION
    assert waited[0].llmSessionWaitResult == "SERVED"
    assert waited[0].llmSessionWaitMs == 0


async def test_question_that_was_answered_does_not_release():
    """질문을 받자마자(2초 안) 답해도, 그 질문을 낸 응답(nextStep == step)으로는 풀리지 않는다."""
    time_ = FakeTime()
    inner = GatedLLM()
    adapter = make_gate(inner, time_, quiet=0)

    adapter.note_question_served(SESSION, STEP)  # 이 답변의 질문을 낸 응답
    await time_.advance(0.5)
    scoring = asyncio.create_task(answer_path(adapter))
    await settle()
    await time_.advance(10)
    assert inner.started == []
    adapter.note_question_served(SESSION, STEP + 1)  # 다음 질문
    await settle()
    assert inner.started == ["evaluate"]
    assert await scoring == SessionWaitResult.SERVED


async def test_max_served_step_is_kept():
    """늦게 끝난 이전 요청이 더 작은 nextStep을 기록해도 최대값이 유지된다."""
    time_ = FakeTime()
    adapter = make_gate(GatedLLM(), time_, quiet=0)
    adapter.note_question_served(SESSION, STEP + 1)
    adapter.note_question_served(SESSION, STEP)
    result = await asyncio.wait_for(answer_path(adapter), 1)
    assert result == SessionWaitResult.SERVED


async def test_other_session_served_does_not_release():
    time_ = FakeTime()
    inner = GatedLLM()
    adapter = make_gate(inner, time_, quiet=0)

    scoring = asyncio.create_task(answer_path(adapter))
    await settle()
    adapter.note_question_served(OTHER_SESSION, STEP + 1)
    await settle()
    assert inner.started == []
    adapter.note_question_served(SESSION, STEP + 1)
    await settle()
    assert inner.started == ["evaluate"]
    await scoring


# --- 다음 질문이 없으면 상한, 면접 종료면 즉시 ----------------------------------------


async def test_without_next_question_proceeds_after_cap(caplog):
    time_ = FakeTime()
    inner = GatedLLM()
    adapter = make_gate(inner, time_, quiet=0)

    with caplog.at_level(logging.INFO, logger="app.llm.priority"):
        scoring = asyncio.create_task(answer_path(adapter))
        await settle()
        await time_.advance(29.9)
        assert inner.started == []
        await time_.advance(0.1)
        assert inner.started == ["evaluate"]  # 상한 뒤 delay 없이 바로
        assert await scoring == SessionWaitResult.TIMEOUT

    waited = [r for r in caplog.records if r.getMessage() == "LLM 세션 대기 종료"]
    assert waited[0].llmSessionWaitResult == "TIMEOUT"
    assert waited[0].llmSessionWaitMs == 30000


async def test_session_finished_releases_immediately():
    time_ = FakeTime()
    inner = GatedLLM()
    adapter = make_gate(inner, time_, quiet=0)

    scoring = asyncio.create_task(answer_path(adapter))
    await settle()
    await time_.advance(5)
    adapter.note_session_finished(SESSION)
    await settle()
    assert inner.started == ["evaluate"]
    assert await scoring == SessionWaitResult.FINISHED


async def test_session_finished_before_wait_does_not_wait():
    time_ = FakeTime()
    adapter = make_gate(GatedLLM(), time_, quiet=0)
    adapter.note_session_finished(SESSION)  # interview.completed가 마지막 답변보다 먼저 소비됐다
    await time_.advance(3)
    result = await asyncio.wait_for(answer_path(adapter), 1)
    assert result == SessionWaitResult.FINISHED


async def test_session_wait_is_outside_semaphore():
    """세션 대기 중인 채점이 다른 채점(리포트)의 세마포어를 막지 않는다."""
    time_ = FakeTime()
    inner = GatedLLM()
    adapter = make_gate(inner, time_, delay=3.0, quiet=0)

    scoring = asyncio.create_task(answer_path(adapter))
    report = asyncio.create_task(adapter.generate_report(REPORT))
    await settle()
    await time_.advance(3)  # 리포트는 delay 3s 뒤 시작
    assert len(inner.report_requests) == 1
    await report
    adapter.note_session_finished(SESSION)
    await scoring


# --- 리포트·직접 채점은 기존 delay 경로 ------------------------------------------------


async def test_report_and_plain_evaluate_keep_delay_without_session_wait():
    time_ = FakeTime()
    inner = GatedLLM()
    adapter = make_gate(inner, time_, delay=3.0, quiet=0)

    direct = asyncio.create_task(adapter.evaluate_answer(EVALUATION))  # 리포트 워커 직접 채점
    await settle()
    await time_.advance(2.9)
    assert inner.started == []
    await time_.advance(0.1)  # 세션 기록 없이 delay만으로 시작
    assert inner.started == ["evaluate"]
    await direct


# --- 상태 정리·설정 ---------------------------------------------------------------------


async def test_old_sessions_are_pruned_on_record():
    time_ = FakeTime()
    adapter = make_gate(GatedLLM(), time_, session_retention_seconds=1800)
    adapter.note_question_served(SESSION, 2)
    await time_.advance(1000)
    adapter.note_question_served(OTHER_SESSION, 2)
    assert adapter.tracked_sessions == 2
    await time_.advance(900)  # SESSION은 1900s, OTHER_SESSION은 900s 전 갱신
    adapter.note_session_finished(3)
    assert adapter.tracked_sessions == 2
    assert SESSION not in adapter._sessions


async def test_fake_provider_has_no_session_wait():
    settings = Settings(llm_provider="fake")
    adapter = wrap_with_priority(create_llm_adapter(settings), settings)
    assert adapter._session_wait_seconds == 0
    result = await asyncio.wait_for(adapter.wait_for_next_question(SESSION, STEP), 1)
    assert result == SessionWaitResult.DISABLED


async def test_wrap_with_priority_uses_session_wait_setting():
    settings = Settings(llm_provider="ollama", llm_background_session_wait_seconds=12.5)
    adapter = wrap_with_priority(create_llm_adapter(settings), settings)
    assert adapter._session_wait_seconds == 12.5
    await adapter.aclose()


def test_settings_defaults():
    settings = Settings()
    assert settings.llm_background_delay_seconds == 3.0
    assert settings.llm_background_session_wait_seconds == DEFAULT_SESSION_WAIT_SECONDS == 30.0


# --- 호출 지점: answer_service, report_service, /next 라우터 ---------------------------


class RecordingGate:
    def __init__(self) -> None:
        self.calls: list = []

    def note_question_served(self, session_id, next_step):
        self.calls.append(("served", session_id, next_step))

    def note_session_finished(self, session_id):
        self.calls.append(("finished", session_id))

    async def wait_for_next_question(self, session_id, answered_step):
        self.calls.append(("wait", session_id, answered_step))
        return SessionWaitResult.SERVED

    async def evaluate_answer_after_session_wait(self, request):
        self.calls.append(("evaluate_after_wait",))
        return await PlainLLM().evaluate_answer(request)


class PlainLLM:
    def __init__(self) -> None:
        self.calls = 0

    async def evaluate_answer(self, request):
        from app.llm.base import AnswerEvaluation

        self.calls += 1
        return AnswerEvaluation(score=70, feedback="f", summary="s", intents=[], emotions=[])


class ScoringRepo:
    def __init__(self) -> None:
        self.saved = None

    async def is_processed(self, event_id, group):
        return False

    async def get_qa_log_for_scoring(self, qa_log_id):
        return QaLogForScoring(
            idx=qa_log_id,
            session_idx=SESSION,
            step=1,
            question_type="MAIN",
            question_text="질문",
            answer_text="답변입니다.",
            analysis_status="PENDING",
            occupation="ICT",
            experience="NEW",
        )

    async def claim_for_analysis(self, qa_log_id):
        return True

    def transaction(self):
        class _Tx:
            async def __aenter__(self):
                return object()

            async def __aexit__(self, *exc):
                return False

        return _Tx()

    async def mark_processed(self, conn, event_id, group):
        return True

    async def save_analysis(self, conn, qa_log_id, values):
        self.saved = values
        return True


def _answer_payload(step: int = STEP) -> AnswerSubmittedPayload:
    return AnswerSubmittedPayload(
        session_id=SESSION,
        user_id=1,
        qa_log_id=5,
        step=step,
        occupation="ICT",
        experience="NEW",
        question_text="q",
        answer_text="a",
    )


async def test_answer_service_waits_for_session_then_scores_without_delay():
    gate = RecordingGate()
    llm = PlainLLM()
    service = AnswerScoringService(ScoringRepo(), FakeRepository([]), llm, session_gate=gate)
    result = await service.process(uuid.uuid4(), _answer_payload(step=3))
    assert result.score == Decimal("70.00")
    assert gate.calls == [
        ("wait", SESSION, 3),  # payload.step을 그대로 넘긴다
        ("evaluate_after_wait",),
    ]
    assert llm.calls == 0  # delay 경로(evaluate_answer)를 타지 않는다


async def test_answer_service_without_gate_uses_plain_evaluate():
    llm = PlainLLM()
    result = await AnswerScoringService(ScoringRepo(), FakeRepository([]), llm).process(
        uuid.uuid4(), _answer_payload()
    )
    assert result.outcome == Outcome.PROCESSED
    assert llm.calls == 1


async def test_answer_service_with_real_gate_end_to_end():
    """실제 PriorityLLMAdapter: 다음 질문 응답 기록 전에는 채점 LLM을 호출하지 않는다."""
    time_ = FakeTime()
    inner = GatedLLM()
    adapter = make_gate(inner, time_, quiet=0)
    service = AnswerScoringService(ScoringRepo(), FakeRepository([]), adapter, session_gate=adapter)

    task = asyncio.create_task(service.process(uuid.uuid4(), _answer_payload()))
    await settle()
    await time_.advance(15)
    assert inner.started == []
    adapter.note_question_served(SESSION, STEP + 1)
    await settle()
    assert inner.started == ["evaluate"]
    assert (await task).outcome == Outcome.PROCESSED


class DuplicateReportRepo:
    async def is_processed(self, event_id, group):
        return True

    async def get_session(self, session_id):
        return None

    async def get_report(self, session_id):
        return None


async def test_report_service_notes_session_finished_and_does_not_wait():
    gate = RecordingGate()
    service = ReportService(
        DuplicateReportRepo(), FakeRepository([]), PlainLLM(), session_gate=gate
    )
    payload = InterviewCompletedPayload(
        session_id=SESSION, user_id=1, occupation="ICT", experience="NEW", total_questions=1
    )
    result = await service.process(uuid.uuid4(), payload)
    assert result.outcome == Outcome.DUPLICATE
    assert gate.calls == [("finished", SESSION)]


class _NextService:
    def __init__(self, fail: bool = False, delay: float = 0.0) -> None:
        self.fail = fail
        self.delay = delay

    async def next_question(self, **kwargs):
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.fail:
            raise RuntimeError("boom")
        from app.core.enums import QuestionType
        from app.questions.service import QuestionResult

        return QuestionResult(
            question_type=QuestionType.MAIN,
            question_text="다음 질문",
            knowledge_id=1,
            ideal_answer_summary=None,
            fallback=False,
        )


NEXT_BODY = {
    "sessionId": SESSION,
    "occupation": "ICT",
    "experience": "EXPERIENCED",
    "nextStep": 2,
    "maxQuestions": 5,
    "qaHistory": [
        {
            "step": 1,
            "questionType": "MAIN",
            "questionText": "q",
            "answerText": "a",
            "knowledgeId": 1,
        }
    ],
    "previousQuestions": [],
}


async def _post_next(service, gate, deadline: float | None = None):
    app = create_app(lifespan=None)
    app.dependency_overrides[get_question_service] = lambda: service
    app.dependency_overrides[get_session_gate] = lambda: gate
    if deadline is not None:
        app.dependency_overrides[get_request_deadline_seconds] = lambda: deadline
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        return await client.post("/ai/v1/questions/next", json=NEXT_BODY)


async def test_next_router_notes_question_served_on_success():
    gate = RecordingGate()
    response = await _post_next(_NextService(), gate)
    assert response.status_code == 200
    assert gate.calls == [("served", SESSION, 2)]  # body.nextStep


async def test_next_router_notes_question_served_on_failure_and_deadline():
    gate = RecordingGate()
    response = await _post_next(_NextService(fail=True), gate)
    assert response.status_code == 500
    response = await _post_next(_NextService(delay=1.0), gate, deadline=0.02)
    assert response.status_code == 503
    assert gate.calls == [("served", SESSION, 2), ("served", SESSION, 2)]


async def test_next_router_without_gate_still_works():
    app = create_app(lifespan=None)
    app.dependency_overrides[get_question_service] = lambda: _NextService()
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/ai/v1/questions/next", json=NEXT_BODY)
    assert response.status_code == 200

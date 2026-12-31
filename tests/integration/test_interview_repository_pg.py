"""PgInterviewRepository·AnswerScoringService·ReportService를 실제 PostgreSQL
(backend Flyway 스키마)에 붙여 검증한다. LLM은 이 파일의 가짜 어댑터를 쓴다.

시드는 테스트마다 새로 만든다 (interview_sessions → interview_qa_logs).
"""

import asyncio
import uuid
from collections.abc import Sequence
from decimal import Decimal

import psycopg
import pytest
from psycopg_pool import PoolTimeout

from app.consumers.events import (
    AnswerSubmittedPayload,
    InterviewCompletedPayload,
    InvalidEventError,
    ReportStatus,
)
from app.consumers.retry import is_retryable
from app.core.enums import Experience, Occupation
from app.db.interview_repository import (
    AnalysisValues,
    IncompleteReportError,
    NewReport,
    PgInterviewRepository,
)
from app.llm.base import (
    AnswerEvaluation,
    AnswerEvaluationRequest,
    CategoryScores,
    IntentCategory,
    LLMTimeoutError,
    ReportRequest,
    ReportResult,
)
from app.scoring.answer_service import AnswerScoringService
from app.scoring.policy import ReportNotReadyError
from app.scoring.report_service import ReportService
from app.scoring.results import Outcome
from tests.fakes import FakeRepository
from tests.integration.conftest import SeedRow, insert_knowledge, next_user_idx, unit_vector

pytestmark = pytest.mark.integration

ANSWER_GROUP = "ai-answer-analyzer"
REPORT_GROUP = "ai-report-generator"


# --- 가짜 LLM ---------------------------------------------------------------


class StubLLM:
    """evaluate_answer는 scores 순서대로(없으면 default_score), generate_report는 고정 결과."""

    def __init__(self, *, default_score: float = 80.0, scores: Sequence[float] = ()) -> None:
        self.default_score = default_score
        self.scores = list(scores)
        self.evaluate_calls: list[AnswerEvaluationRequest] = []
        self.report_calls: list[ReportRequest] = []
        self.evaluate_errors: list[Exception] = []
        self.report_errors: list[Exception] = []
        self.on_evaluate = None  # async callable, 다음 evaluate_answer에서 한 번 호출

    async def generate_follow_up(self, request):  # pragma: no cover - 이 테스트에서 안 씀
        raise NotImplementedError

    async def evaluate_answer(self, request: AnswerEvaluationRequest) -> AnswerEvaluation:
        self.evaluate_calls.append(request)
        if self.on_evaluate is not None:
            hook, self.on_evaluate = self.on_evaluate, None
            await hook()
        if self.evaluate_errors:
            raise self.evaluate_errors.pop(0)
        score = self.scores.pop(0) if self.scores else self.default_score
        return AnswerEvaluation(score=score, feedback="피드백", summary="요약")

    async def generate_report(self, request: ReportRequest) -> ReportResult:
        self.report_calls.append(request)
        if self.report_errors:
            raise self.report_errors.pop(0)
        return ReportResult(
            category_scores=CategoryScores(expertise=81.5, logic=70, communication=90, attitude=88),
            overall_feedback="총평",
            strengths=["강점1"],
            weaknesses=["약점1", "약점2"],
        )

    async def aclose(self) -> None:
        return None


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0
        self.on_sleep = None  # async callable, 첫 sleep에서 한 번 호출

    def __call__(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.now += seconds
        if self.on_sleep is not None:
            hook, self.on_sleep = self.on_sleep, None
            await hook()


# --- 시드 --------------------------------------------------------------------


def seed_session(
    conninfo: str,
    statuses: Sequence[str],
    *,
    session_status: str = "ANALYZING",
    knowledge_idx: Sequence[int | None] | None = None,
    answers: Sequence[str | None] | None = None,
) -> tuple[int, int, list[int]]:
    """(user_idx, session_idx, [qa_log_idx...]) — 문항 step은 1부터."""
    with psycopg.connect(conninfo, autocommit=True) as conn:
        user_idx = next_user_idx()
        session_idx = conn.execute(
            "INSERT INTO interview_sessions (user_idx, occupation, experience, status) "
            "VALUES (%s, 'ICT', 'NEW', %s) RETURNING idx",
            (user_idx, session_status),
        ).fetchone()[0]
        qa_ids = []
        for i, status in enumerate(statuses):
            answer = answers[i] if answers is not None else f"DB 답변 {i + 1}"
            kidx = knowledge_idx[i] if knowledge_idx is not None else None
            qa_ids.append(
                conn.execute(
                    "INSERT INTO interview_qa_logs (session_idx, step, question_type, "
                    "question_text, answer_text, analysis_status, knowledge_idx) "
                    "VALUES (%s, %s, 'MAIN', %s, %s, %s, %s) RETURNING idx",
                    (session_idx, i + 1, f"DB 질문 {i + 1}", answer, status, kidx),
                ).fetchone()[0]
            )
    return user_idx, session_idx, qa_ids


def set_qa_completed(conninfo: str, qa_idx: int, score: str) -> None:
    with psycopg.connect(conninfo, autocommit=True) as conn:
        conn.execute(
            "UPDATE interview_qa_logs SET analysis_status = 'COMPLETED', score = %s, "
            "ai_feedback = '기존 피드백' WHERE idx = %s",
            (Decimal(score), qa_idx),
        )


def fetch_one(conninfo: str, sql: str, params: tuple = ()):
    with psycopg.connect(conninfo, autocommit=True) as conn:
        return conn.execute(sql, params).fetchone()


def qa_state(conninfo: str, qa_idx: int):
    return fetch_one(
        conninfo,
        "SELECT analysis_status, score, ai_feedback, answer_summary FROM interview_qa_logs "
        "WHERE idx = %s",
        (qa_idx,),
    )


def session_state(conninfo: str, session_idx: int):
    return fetch_one(
        conninfo,
        "SELECT status, completed_at FROM interview_sessions WHERE idx = %s",
        (session_idx,),
    )


def processed(conninfo: str, event_id: uuid.UUID) -> list[str]:
    with psycopg.connect(conninfo, autocommit=True) as conn:
        rows = conn.execute(
            "SELECT consumer_group FROM processed_events WHERE event_id = %s", (event_id,)
        ).fetchall()
    return [row[0] for row in rows]


def delete_user_sessions(conninfo: str, user_idx: int) -> None:
    """회원 탈퇴 때 면접 서비스가 하는 삭제. 문항·리포트는 세션의 CASCADE로 함께 지워진다."""
    with psycopg.connect(conninfo, autocommit=True) as conn:
        conn.execute("DELETE FROM interview_sessions WHERE user_idx = %s", (user_idx,))


def answer_payload(session_idx: int, qa_idx: int, user_idx: int = 1) -> AnswerSubmittedPayload:
    return AnswerSubmittedPayload(
        session_id=session_idx,
        user_id=user_idx,
        qa_log_id=qa_idx,
        step=1,
        occupation="ICT",
        experience="NEW",
        question_text="이벤트 질문",
        answer_text="이벤트 답변",
    )


def completed_payload(session_idx: int, user_idx: int, total: int) -> InterviewCompletedPayload:
    return InterviewCompletedPayload(
        session_id=session_idx,
        user_id=user_idx,
        occupation="ICT",
        experience="NEW",
        total_questions=total,
    )


@pytest.fixture
def repo(pool) -> PgInterviewRepository:
    return PgInterviewRepository(pool)


def report_service(
    repo, llm, clock: FakeClock | None = None, wait: float = 6.0, knowledge=None
) -> ReportService:
    clock = clock or FakeClock()
    return ReportService(
        repo,
        knowledge or FakeRepository([]),
        llm,
        pending_wait_seconds=wait,
        pending_poll_seconds=2.0,
        clock=clock,
        sleep=clock.sleep,
    )


# --- 리포지토리 SQL -----------------------------------------------------------


async def test_mark_processed_on_conflict(repo):
    event_id = uuid.uuid4()
    assert not await repo.is_processed(event_id, ANSWER_GROUP)
    async with repo.transaction() as conn:
        assert await repo.mark_processed(conn, event_id, ANSWER_GROUP)
    async with repo.transaction() as conn:
        assert not await repo.mark_processed(conn, event_id, ANSWER_GROUP)
        # 다른 그룹은 별개
        assert await repo.mark_processed(conn, event_id, REPORT_GROUP)
    assert await repo.is_processed(event_id, ANSWER_GROUP)


async def test_mark_processed_rolled_back_with_transaction(repo):
    event_id = uuid.uuid4()
    with pytest.raises(RuntimeError):
        async with repo.transaction() as conn:
            assert await repo.mark_processed(conn, event_id, ANSWER_GROUP)
            raise RuntimeError("rollback")
    assert not await repo.is_processed(event_id, ANSWER_GROUP)


async def test_claim_save_and_fail_are_conditional(repo, postgres):
    _, session_idx, qa = seed_session(
        postgres.conninfo, ["PENDING", "COMPLETED", "SKIPPED", "FAILED", "ANALYZING"]
    )
    _, other_session, [other_qa] = seed_session(postgres.conninfo, ["ANALYZING"])
    assert await repo.claim_for_analysis(qa[0])  # PENDING
    assert not await repo.claim_for_analysis(qa[1])  # COMPLETED
    assert not await repo.claim_for_analysis(qa[2])  # SKIPPED
    assert await repo.claim_for_analysis(qa[3])  # FAILED (DLQ 재처리)
    assert await repo.claim_for_analysis(qa[4])  # ANALYZING (재시도·인수)
    assert not await repo.claim_for_analysis(10**12)  # 없는 행

    values = AnalysisValues(score=Decimal("85.56"), ai_feedback="fb", answer_summary="sm")
    async with repo.transaction() as conn:
        assert await repo.save_analysis(conn, qa[0], values)
        assert not await repo.save_analysis(conn, qa[1], values)  # ANALYZING 아님
    assert qa_state(postgres.conninfo, qa[0]) == ("COMPLETED", Decimal("85.56"), "fb", "sm")
    assert qa_state(postgres.conninfo, qa[1])[2] is None  # COMPLETED 행은 그대로

    # 다른 세션 id로는 바꾸지 않는다
    assert not await repo.mark_analysis_failed(qa[4], other_session)
    assert not await repo.mark_analysis_failed(other_qa, session_idx)
    assert qa_state(postgres.conninfo, qa[4])[0] == "ANALYZING"
    assert qa_state(postgres.conninfo, other_qa)[0] == "ANALYZING"

    assert await repo.mark_analysis_failed(qa[4], session_idx)  # ANALYZING → FAILED
    assert not await repo.mark_analysis_failed(qa[0], session_idx)  # COMPLETED는 그대로
    assert not await repo.mark_analysis_failed(qa[2], session_idx)  # SKIPPED는 그대로
    assert qa_state(postgres.conninfo, qa[4])[0] == "FAILED"


async def test_save_analysis_stores_answer_tags(repo, postgres):
    """AIS-46: 답변 의도·감정 태그를 JSONB로 저장하고 세션 문항 조회에서 읽는다."""
    _, session_idx, qa = seed_session(postgres.conninfo, ["PENDING", "PENDING"])
    intents = [{"text": "협업 경험", "expression": "", "category": "personality"}]
    emotions = [{"text": "협업 경험", "expression": "", "category": "neutral"}]
    tagged = AnalysisValues(
        score=Decimal("70"),
        ai_feedback="fb",
        answer_summary="sm",
        answer_intents=intents,
        answer_emotions=emotions,
    )
    untagged = AnalysisValues(score=Decimal("60"), ai_feedback="fb", answer_summary="sm")
    assert await repo.claim_for_analysis(qa[0])
    assert await repo.claim_for_analysis(qa[1])
    async with repo.transaction() as conn:
        assert await repo.save_analysis(conn, qa[0], tagged)
        assert await repo.save_analysis(conn, qa[1], untagged)
    rows = {row.idx: row for row in await repo.list_session_qa_logs(session_idx)}
    assert rows[qa[0]].answer_intents == intents
    assert rows[qa[0]].answer_emotions == emotions
    assert rows[qa[1]].answer_intents == []
    assert rows[qa[1]].answer_emotions == []


async def test_get_qa_log_for_scoring_reads_knowledge_idx(repo, postgres):
    _, session_idx, qa = seed_session(
        postgres.conninfo, ["PENDING"] * 3, knowledge_idx=[10**12, None, None]
    )
    row = await repo.get_qa_log_for_scoring(qa[0])
    assert (row.session_idx, row.question_text) == (session_idx, "DB 질문 1")
    assert (row.occupation, row.experience) == ("ICT", "NEW")
    assert row.knowledge_idx == 10**12
    assert (await repo.get_qa_log_for_scoring(qa[1])).knowledge_idx is None
    assert await repo.get_qa_log_for_scoring(10**12) is None

    rows = await repo.list_session_qa_logs(session_idx)
    assert [row.step for row in rows] == [1, 2, 3]


async def test_session_transitions(repo, postgres):
    _, analyzing, _ = seed_session(postgres.conninfo, [], session_status="ANALYZING")
    _, failed, _ = seed_session(postgres.conninfo, [], session_status="FAILED")
    _, in_progress, _ = seed_session(postgres.conninfo, [], session_status="IN_PROGRESS")

    async with repo.transaction() as conn:
        assert await repo.complete_session(conn, analyzing)
        assert await repo.complete_session(conn, failed)  # FAILED → COMPLETED 복구
        assert not await repo.complete_session(conn, analyzing)  # 이미 COMPLETED
        assert not await repo.complete_session(conn, in_progress)
    status, completed_at = session_state(postgres.conninfo, analyzing)
    assert status == "COMPLETED"
    assert completed_at is not None
    assert session_state(postgres.conninfo, in_progress) == ("IN_PROGRESS", None)

    assert not await repo.fail_session(analyzing)  # COMPLETED는 FAILED로 안 바뀜
    _, analyzing2, _ = seed_session(postgres.conninfo, [], session_status="ANALYZING")
    assert await repo.fail_session(analyzing2)
    assert session_state(postgres.conninfo, analyzing2)[0] == "FAILED"

    session = await repo.get_session(analyzing2)
    assert session.status == "FAILED"
    assert await repo.get_session(10**12) is None


async def test_insert_report_jsonb_decimal_and_conflict(repo, postgres):
    _, session_idx, _ = seed_session(postgres.conninfo, [])
    report = NewReport(
        session_idx=session_idx,
        total_score=Decimal("85.56"),
        category_scores={"expertise": 81.5, "logic": 70.0, "communication": 90.0, "attitude": 88},
        overall_feedback="총평",
        strengths=["강점"],
        weaknesses=["약점1", "약점2"],
    )
    async with repo.transaction() as conn:
        first = await repo.insert_report(conn, report)
    assert first.created
    assert first.total_score == Decimal("85.56")

    async with repo.transaction() as conn:
        second = await repo.insert_report(
            conn, NewReport(**{**report.__dict__, "total_score": Decimal("10.00")})
        )
    assert not second.created
    assert second.idx == first.idx
    assert second.total_score == Decimal("85.56")  # 기존 행 유지

    row = fetch_one(
        postgres.conninfo,
        "SELECT total_score, category_scores, strengths, weaknesses, overall_feedback "
        "FROM interview_reports WHERE session_idx = %s",
        (session_idx,),
    )
    assert row[0] == Decimal("85.56")
    assert row[1] == {"expertise": 81.5, "logic": 70.0, "communication": 90.0, "attitude": 88}
    assert row[2] == ["강점"]
    assert row[3] == ["약점1", "약점2"]
    assert row[4] == "총평"
    got = await repo.get_report(session_idx)
    assert (got.idx, got.total_score) == (first.idx, Decimal("85.56"))


async def test_insert_report_rejects_null_score_before_insert(repo, postgres):
    """점수 없는 리포트는 INSERT하지 않고, 같은 트랜잭션의 processed_events도 롤백된다 (AIS-67)."""
    _, session_idx, _ = seed_session(postgres.conninfo, [])
    event_id = uuid.uuid4()
    report = NewReport(
        session_idx=session_idx,
        total_score=None,
        category_scores={"expertise": 81.5, "logic": 70.0, "communication": 90.0, "attitude": 88},
        overall_feedback="총평",
        strengths=["강점"],
        weaknesses=["약점"],
    )
    with pytest.raises(IncompleteReportError):
        async with repo.transaction() as conn:
            assert await repo.mark_processed(conn, event_id, REPORT_GROUP)
            await repo.insert_report(conn, report)
    assert await repo.get_report(session_idx) is None
    assert processed(postgres.conninfo, event_id) == []


# --- AnswerScoringService ---------------------------------------------------


async def test_answer_scoring_saves_and_skips_duplicate(repo, postgres):
    user_idx, session_idx, [qa_idx] = seed_session(postgres.conninfo, ["PENDING"])
    llm = StubLLM(scores=[85.555])
    service = AnswerScoringService(repo, FakeRepository([]), llm)
    event_id = uuid.uuid4()

    result = await service.process(event_id, answer_payload(session_idx, qa_idx, user_idx))
    assert result.outcome == Outcome.PROCESSED
    assert result.score == Decimal("85.56")
    assert qa_state(postgres.conninfo, qa_idx) == ("COMPLETED", Decimal("85.56"), "피드백", "요약")
    assert processed(postgres.conninfo, event_id) == [ANSWER_GROUP]
    # 이벤트 본문이 아니라 DB 값으로 채점한다
    assert llm.evaluate_calls[0].question_text == "DB 질문 1"
    assert llm.evaluate_calls[0].answer_text == "DB 답변 1"

    again = await service.process(event_id, answer_payload(session_idx, qa_idx, user_idx))
    assert again.outcome == Outcome.DUPLICATE
    assert len(llm.evaluate_calls) == 1


async def test_answer_scoring_skips_completed_and_skipped(repo, postgres):
    _, session_idx, qa = seed_session(postgres.conninfo, ["SKIPPED", "PENDING"])
    set_qa_completed(postgres.conninfo, qa[1], "70")
    llm = StubLLM()
    service = AnswerScoringService(repo, FakeRepository([]), llm)
    for qa_idx in qa:
        event_id = uuid.uuid4()
        result = await service.process(event_id, answer_payload(session_idx, qa_idx))
        assert result.outcome == Outcome.SKIPPED
        assert processed(postgres.conninfo, event_id) == [ANSWER_GROUP]
    assert llm.evaluate_calls == []
    assert qa_state(postgres.conninfo, qa[0])[0] == "SKIPPED"


async def test_answer_scoring_invalid_event(repo, postgres):
    _, session_idx, [qa_idx] = seed_session(postgres.conninfo, ["PENDING"])
    service = AnswerScoringService(repo, FakeRepository([]), StubLLM())
    with pytest.raises(InvalidEventError):
        await service.process(uuid.uuid4(), answer_payload(session_idx, 10**12))
    with pytest.raises(InvalidEventError):
        await service.process(uuid.uuid4(), answer_payload(session_idx + 10**9, qa_idx))
    assert qa_state(postgres.conninfo, qa_idx)[0] == "PENDING"


async def test_answer_scoring_llm_error_then_retry_then_dead_letter(repo, postgres):
    _, session_idx, [qa_idx] = seed_session(postgres.conninfo, ["PENDING"])
    llm = StubLLM()
    llm.evaluate_errors = [LLMTimeoutError("t1"), LLMTimeoutError("t2")]
    service = AnswerScoringService(repo, FakeRepository([]), llm)
    event_id = uuid.uuid4()
    payload = answer_payload(session_idx, qa_idx)

    with pytest.raises(LLMTimeoutError):
        await service.process(event_id, payload)
    assert qa_state(postgres.conninfo, qa_idx)[0] == "ANALYZING"
    assert processed(postgres.conninfo, event_id) == []

    # 같은 이벤트 재시도: ANALYZING을 다시 claim
    with pytest.raises(LLMTimeoutError):
        await service.process(event_id, payload)

    # 재시도 소진 → DLQ 훅
    assert await service.on_dead_letter(payload)
    assert qa_state(postgres.conninfo, qa_idx)[0] == "FAILED"
    assert processed(postgres.conninfo, event_id) == []

    # DLQ 재처리 시 FAILED 문항도 다시 채점된다
    result = await service.process(event_id, payload)
    assert result.outcome == Outcome.PROCESSED
    assert qa_state(postgres.conninfo, qa_idx)[0] == "COMPLETED"


async def test_answer_dead_letter_ignores_other_session(repo, postgres):
    """이벤트 sessionId와 문항의 세션이 다르면 DLQ 훅이 문항을 FAILED로 바꾸지 않는다."""
    _, session_idx, [qa_idx] = seed_session(postgres.conninfo, ["ANALYZING"])
    _, other_session, _ = seed_session(postgres.conninfo, [])
    service = AnswerScoringService(repo, FakeRepository([]), StubLLM())

    assert not await service.on_dead_letter(answer_payload(other_session, qa_idx))
    assert qa_state(postgres.conninfo, qa_idx)[0] == "ANALYZING"
    assert await service.on_dead_letter(answer_payload(session_idx, qa_idx))
    assert qa_state(postgres.conninfo, qa_idx)[0] == "FAILED"


# --- 채점의 근거 지식 (Worker DB, AIS-105) -----------------------------------------


class CountingKnowledge:
    """실제 저장소를 감싸 조회 번호를 기록하고, `error`가 있으면 던진다."""

    def __init__(self, inner=None, error: Exception | None = None) -> None:
        self.inner = inner
        self.error = error
        self.calls: list[int] = []

    async def find_by_idx(self, idx: int):
        self.calls.append(idx)
        if self.error is not None:
            raise self.error
        return await self.inner.find_by_idx(idx)


@pytest.fixture
def knowledge_idx(worker_db):
    [idx] = insert_knowledge(
        worker_db.conninfo,
        [
            SeedRow(
                occupation=Occupation.SM,  # 다른 모듈 COMBO_*에 배정되지 않은 조합
                experience=Experience.NEW,
                question_text="채점 지식 확인용 질문",
                ideal_answer="모범 답안",
                intent_category="personality",
                embedding=unit_vector(700),
            )
        ],
    )
    yield idx
    with psycopg.connect(worker_db.conninfo, autocommit=True) as conn:
        conn.execute("DELETE FROM interview_knowledge WHERE idx = %s", (idx,))


@pytest.mark.parametrize("path", ["answer", "report"])
async def test_scoring_reads_knowledge_from_worker_db(
    repo, postgres, knowledge_repo, knowledge_idx, path
):
    """두 채점 경로 모두 번호가 있으면 읽고, 행이 없거나 NULL이면 모범 답안 없이 채점한다."""
    user_idx, session_idx, qa = seed_session(
        postgres.conninfo, ["PENDING"] * 3, knowledge_idx=[knowledge_idx, 10**12, None]
    )
    knowledge = CountingKnowledge(knowledge_repo)
    llm = StubLLM()
    if path == "answer":
        service = AnswerScoringService(repo, knowledge, llm)
        for qa_idx in qa:
            await service.process(uuid.uuid4(), answer_payload(session_idx, qa_idx))
    else:
        service = report_service(repo, llm, wait=0, knowledge=knowledge)
        await service.process(uuid.uuid4(), completed_payload(session_idx, user_idx, 3))
    assert [(r.ideal_answer, r.intent_category) for r in llm.evaluate_calls] == [
        ("모범 답안", IntentCategory.PERSONALITY),
        (None, None),
        (None, None),
    ]
    assert knowledge.calls == [knowledge_idx, 10**12]


async def test_answer_scoring_propagates_worker_db_failure(repo, postgres):
    """Worker DB 오류는 "지식 없음"이 아니다. 채점하지 않고 재시도로 보낸다."""
    _, session_idx, [qa_idx] = seed_session(postgres.conninfo, ["PENDING"], knowledge_idx=[1])
    llm = StubLLM()
    service = AnswerScoringService(repo, CountingKnowledge(error=PoolTimeout("down")), llm)
    event_id = uuid.uuid4()
    with pytest.raises(PoolTimeout) as error:
        await service.process(event_id, answer_payload(session_idx, qa_idx))
    assert is_retryable(error.value)
    assert llm.evaluate_calls == []
    assert qa_state(postgres.conninfo, qa_idx)[0] == "PENDING"
    assert processed(postgres.conninfo, event_id) == []


async def test_report_direct_scoring_propagates_worker_db_failure(repo, postgres):
    user_idx, session_idx, [qa_idx] = seed_session(
        postgres.conninfo, ["PENDING"], knowledge_idx=[1]
    )
    llm = StubLLM()
    service = report_service(
        repo, llm, wait=0, knowledge=CountingKnowledge(error=PoolTimeout("down"))
    )
    event_id = uuid.uuid4()
    with pytest.raises(PoolTimeout):
        await service.process(event_id, completed_payload(session_idx, user_idx, 1))
    assert llm.evaluate_calls == [] and llm.report_calls == []
    assert qa_state(postgres.conninfo, qa_idx)[0] == "FAILED"  # 재시도에서 바로 다시 채점한다
    assert processed(postgres.conninfo, event_id) == []


async def test_report_recheck_does_not_read_knowledge_again(
    repo, postgres, knowledge_repo, knowledge_idx
):
    """직접 채점 중 다른 쪽이 먼저 저장하면 상태만 다시 확인한다."""
    user_idx, session_idx, [qa_idx] = seed_session(
        postgres.conninfo, ["PENDING"], knowledge_idx=[knowledge_idx]
    )
    knowledge = CountingKnowledge(knowledge_repo)
    llm = StubLLM()

    async def saved_elsewhere():
        set_qa_completed(postgres.conninfo, qa_idx, "90")

    llm.on_evaluate = saved_elsewhere
    result = await report_service(repo, llm, wait=0, knowledge=knowledge).process(
        uuid.uuid4(), completed_payload(session_idx, user_idx, 1)
    )
    assert result.publication.total_score == 90.0
    assert knowledge.calls == [knowledge_idx]


# --- ReportService -----------------------------------------------------------


async def test_report_happy_path_and_duplicate_republish(repo, postgres):
    user_idx, session_idx, qa = seed_session(postgres.conninfo, ["PENDING", "PENDING", "SKIPPED"])
    set_qa_completed(postgres.conninfo, qa[0], "80.00")
    set_qa_completed(postgres.conninfo, qa[1], "70.01")
    llm = StubLLM()
    service = report_service(repo, llm)
    event_id = uuid.uuid4()
    payload = completed_payload(session_idx, user_idx, 2)

    result = await service.process(event_id, payload)
    assert result.outcome == Outcome.PROCESSED
    pub = result.publication
    assert pub.status == ReportStatus.COMPLETED
    assert (pub.session_id, pub.user_id) == (session_idx, user_idx)
    assert pub.total_score == 75.01  # (80.00 + 70.01) / 2 = 75.005 → 75.01
    assert llm.evaluate_calls == []
    assert [item.step for item in llm.report_calls[0].items] == [1, 2]  # SKIPPED 제외

    status, completed_at = session_state(postgres.conninfo, session_idx)
    assert status == "COMPLETED"
    assert completed_at is not None
    assert processed(postgres.conninfo, event_id) == [REPORT_GROUP]
    report = await repo.get_report(session_idx)
    assert report.idx == pub.report_id
    assert report.total_score == Decimal("75.01")

    # 같은 이벤트 재전달(발행 실패 후 오프셋 미커밋) → 리포트를 다시 만들지 않고 재발행
    again = await service.process(event_id, payload)
    assert again.outcome == Outcome.REPUBLISH
    assert again.publication == pub
    assert len(llm.report_calls) == 1


async def test_report_reissued_event_with_existing_report(repo, postgres):
    """같은 세션에 새 eventId로 재발행된 interview.completed: 생성 없이 전환·발행만."""
    user_idx, session_idx, qa = seed_session(postgres.conninfo, ["PENDING"])
    set_qa_completed(postgres.conninfo, qa[0], "90")
    llm = StubLLM()
    service = report_service(repo, llm)
    first = await service.process(uuid.uuid4(), completed_payload(session_idx, user_idx, 1))

    # Core API가 FAILED → ANALYZING으로 되돌리고 재발행했다고 가정
    with psycopg.connect(postgres.conninfo, autocommit=True) as conn:
        conn.execute(
            "UPDATE interview_sessions SET status = 'ANALYZING' WHERE idx = %s", (session_idx,)
        )
    second_event = uuid.uuid4()
    second = await service.process(second_event, completed_payload(session_idx, user_idx, 1))
    assert second.outcome == Outcome.PROCESSED
    assert second.publication.report_id == first.publication.report_id
    assert len(llm.report_calls) == 1
    assert session_state(postgres.conninfo, session_idx)[0] == "COMPLETED"
    assert processed(postgres.conninfo, second_event) == [REPORT_GROUP]


async def test_report_recovers_failed_session(repo, postgres):
    user_idx, session_idx, qa = seed_session(
        postgres.conninfo, ["PENDING"], session_status="FAILED"
    )
    set_qa_completed(postgres.conninfo, qa[0], "60")
    result = await report_service(repo, StubLLM()).process(
        uuid.uuid4(), completed_payload(session_idx, user_idx, 1)
    )
    assert result.publication.status == ReportStatus.COMPLETED
    assert session_state(postgres.conninfo, session_idx)[0] == "COMPLETED"


async def test_report_invalid_session(repo, postgres):
    user_idx, in_progress, _ = seed_session(postgres.conninfo, [], session_status="IN_PROGRESS")
    service = report_service(repo, StubLLM())
    with pytest.raises(InvalidEventError):
        await service.process(uuid.uuid4(), completed_payload(in_progress, user_idx, 0))


async def test_deleted_user_events_are_skipped(repo, postgres):
    """회원 탈퇴로 세션이 지워진 뒤 받은 이벤트: 오류 없이 건너뛰고 processed만 기록한다."""
    user_idx, session_idx, [qa_idx] = seed_session(postgres.conninfo, ["PENDING"])
    delete_user_sessions(postgres.conninfo, user_idx)
    llm = StubLLM()
    answer_event, report_event = uuid.uuid4(), uuid.uuid4()

    answer = await AnswerScoringService(repo, FakeRepository([]), llm).process(
        answer_event, answer_payload(session_idx, qa_idx, user_idx)
    )
    report = await report_service(repo, llm).process(
        report_event, completed_payload(session_idx, user_idx, 1)
    )

    assert answer.outcome == report.outcome == Outcome.SKIPPED
    assert report.publication is None
    assert processed(postgres.conninfo, answer_event) == [ANSWER_GROUP]
    assert processed(postgres.conninfo, report_event) == [REPORT_GROUP]
    assert llm.evaluate_calls == [] and llm.report_calls == []


async def test_user_deleted_during_answer_scoring_is_skipped(repo, postgres):
    user_idx, session_idx, [qa_idx] = seed_session(postgres.conninfo, ["PENDING"])
    llm = StubLLM()

    async def withdraw():
        delete_user_sessions(postgres.conninfo, user_idx)

    llm.on_evaluate = withdraw
    result = await AnswerScoringService(repo, FakeRepository([]), llm).process(
        uuid.uuid4(), answer_payload(session_idx, qa_idx, user_idx)
    )
    assert result.outcome == Outcome.SKIPPED
    assert qa_state(postgres.conninfo, qa_idx) is None


async def test_report_race_guard_waits_for_answer_consumer(repo, postgres):
    """대기 중 answer.submitted Consumer가 문항을 끝내면 직접 채점하지 않는다."""
    user_idx, session_idx, qa = seed_session(postgres.conninfo, ["COMPLETED", "PENDING"])
    set_qa_completed(postgres.conninfo, qa[0], "80")
    llm = StubLLM(scores=[60.0])
    answer_service = AnswerScoringService(repo, FakeRepository([]), llm)
    clock = FakeClock()

    async def answer_consumer_finishes():
        await answer_service.process(uuid.uuid4(), answer_payload(session_idx, qa[1], user_idx))

    clock.on_sleep = answer_consumer_finishes
    result = await report_service(repo, llm, clock).process(
        uuid.uuid4(), completed_payload(session_idx, user_idx, 2)
    )
    assert len(llm.evaluate_calls) == 1  # answer Consumer의 채점 1회뿐
    assert clock.now == 2.0  # 한 번 기다리고 끝
    assert result.publication.total_score == 70.0


async def test_report_race_guard_scores_remaining_directly(repo, postgres):
    """대기 후에도 PENDING·ANALYZING·FAILED인 문항은 리포트 워커가 직접 채점한다."""
    user_idx, session_idx, qa = seed_session(
        postgres.conninfo, ["PENDING", "ANALYZING", "FAILED", "SKIPPED", "PENDING"]
    )
    set_qa_completed(postgres.conninfo, qa[4], "100")
    llm = StubLLM(scores=[50.0, 60.0, 70.0])
    clock = FakeClock()
    event_id = uuid.uuid4()

    result = await report_service(repo, llm, clock, wait=6.0).process(
        event_id, completed_payload(session_idx, user_idx, 4)
    )
    assert clock.now == 6.0  # 최대 대기 시간까지 기다렸다
    assert [r.question_text for r in llm.evaluate_calls] == ["DB 질문 1", "DB 질문 2", "DB 질문 3"]
    for qa_idx in qa[:3]:
        assert qa_state(postgres.conninfo, qa_idx)[0] == "COMPLETED"
    assert qa_state(postgres.conninfo, qa[3])[0] == "SKIPPED"
    assert result.publication.total_score == 70.0  # (50+60+70+100)/4
    assert [item.step for item in llm.report_calls[0].items] == [1, 2, 3, 5]
    # 직접 채점은 answer.submitted의 processed_events를 쓰지 않는다
    assert processed(postgres.conninfo, event_id) == [REPORT_GROUP]


async def test_report_direct_scoring_failure_marks_failed_and_retries(repo, postgres):
    user_idx, session_idx, qa = seed_session(postgres.conninfo, ["PENDING"])
    llm = StubLLM()
    llm.evaluate_errors = [LLMTimeoutError("t")]
    service = report_service(repo, llm, wait=0)
    event_id = uuid.uuid4()
    payload = completed_payload(session_idx, user_idx, 1)

    with pytest.raises(LLMTimeoutError):
        await service.process(event_id, payload)
    assert qa_state(postgres.conninfo, qa[0])[0] == "FAILED"
    assert session_state(postgres.conninfo, session_idx)[0] == "ANALYZING"
    assert processed(postgres.conninfo, event_id) == []

    result = await service.process(event_id, payload)  # 재시도
    assert result.outcome == Outcome.PROCESSED
    assert qa_state(postgres.conninfo, qa[0])[0] == "COMPLETED"


async def test_report_direct_scoring_non_llm_failure_also_marks_failed(repo, postgres):
    """직접 채점이 LLMError가 아닌 이유(DB 일시 오류 등)로 실패해도 claim한 문항을 FAILED로
    돌려놓는다. ANALYZING으로 남으면 재시도 때 레이스 가드가 그 문항을
    최대 대기 시간만큼 기다린다."""
    user_idx, session_idx, qa = seed_session(postgres.conninfo, ["PENDING"])
    llm = StubLLM()
    llm.evaluate_errors = [RuntimeError("transient")]
    service = report_service(repo, llm, wait=0)
    event_id = uuid.uuid4()
    payload = completed_payload(session_idx, user_idx, 1)

    with pytest.raises(RuntimeError):
        await service.process(event_id, payload)
    assert qa_state(postgres.conninfo, qa[0])[0] == "FAILED"

    result = await service.process(event_id, payload)  # 재시도
    assert result.outcome == Outcome.PROCESSED
    assert qa_state(postgres.conninfo, qa[0])[0] == "COMPLETED"


async def test_report_not_created_when_taken_over_answer_marked_failed(repo, postgres):
    """리포트 워커가 인수해 채점하는 중에 answer DLQ 훅이 문항을 FAILED로 바꿨다.
    → 저장 0행·상태 FAILED → 리포트를 만들지 않고 ReportNotReadyError(재시도 대상)
    → 재시도에서 FAILED 문항을 다시 직접 채점해 모든 문항으로 리포트를 만든다."""
    user_idx, session_idx, qa = seed_session(postgres.conninfo, ["COMPLETED", "PENDING"])
    set_qa_completed(postgres.conninfo, qa[0], "80")
    llm = StubLLM(scores=[50.0, 60.0])
    answer_service = AnswerScoringService(repo, FakeRepository([]), llm)

    async def answer_dead_letter_hook():
        assert qa_state(postgres.conninfo, qa[1])[0] == "ANALYZING"  # 리포트 워커가 인수했다
        assert await answer_service.on_dead_letter(answer_payload(session_idx, qa[1], user_idx))

    llm.on_evaluate = answer_dead_letter_hook
    service = report_service(repo, llm, wait=0)
    event_id = uuid.uuid4()
    payload = completed_payload(session_idx, user_idx, 2)

    with pytest.raises(ReportNotReadyError):
        await service.process(event_id, payload)
    assert qa_state(postgres.conninfo, qa[1])[0] == "FAILED"
    assert await repo.get_report(session_idx) is None
    assert llm.report_calls == []
    assert session_state(postgres.conninfo, session_idx)[0] == "ANALYZING"
    assert processed(postgres.conninfo, event_id) == []

    result = await service.process(event_id, payload)  # Consumer 재시도
    assert result.outcome == Outcome.PROCESSED
    assert qa_state(postgres.conninfo, qa[1])[:2] == ("COMPLETED", Decimal("60.00"))
    assert [item.step for item in llm.report_calls[0].items] == [1, 2]
    assert result.publication.total_score == 70.0  # (80 + 60) / 2


async def test_report_not_created_while_answer_remains_unscored(repo, postgres):
    """직접 채점에서 claim이 실패했는데(다른 쪽이 인수 중) 문항이 아직 COMPLETED가 아니면
    빠진 문항으로 리포트를 만들지 않는다."""
    user_idx, session_idx, qa = seed_session(postgres.conninfo, ["COMPLETED", "PENDING"])
    set_qa_completed(postgres.conninfo, qa[0], "80")
    llm = StubLLM()
    service = report_service(repo, llm, wait=0)

    async def claim_lost(qa_log_idx: int) -> bool:
        return False  # answer Consumer가 막 인수했다고 가정(상태는 PENDING 그대로)

    repo.claim_for_analysis = claim_lost
    with pytest.raises(ReportNotReadyError):
        await service.process(uuid.uuid4(), completed_payload(session_idx, user_idx, 2))
    assert llm.report_calls == []
    assert await repo.get_report(session_idx) is None


async def test_report_new_event_for_completed_session_is_not_published(repo, postgres):
    """이미 COMPLETED + 리포트 있는 세션에 처음 받는 interview.completed(재발행):
    processed만 기록하고 발행하지 않는다."""
    user_idx, session_idx, qa = seed_session(postgres.conninfo, ["PENDING"])
    set_qa_completed(postgres.conninfo, qa[0], "90")
    llm = StubLLM()
    service = report_service(repo, llm)
    await service.process(uuid.uuid4(), completed_payload(session_idx, user_idx, 1))
    completed_at = session_state(postgres.conninfo, session_idx)[1]

    second_event = uuid.uuid4()
    result = await service.process(second_event, completed_payload(session_idx, user_idx, 1))
    assert result.outcome == Outcome.SKIPPED
    assert result.publication is None
    assert processed(postgres.conninfo, second_event) == [REPORT_GROUP]
    assert len(llm.report_calls) == 1
    assert session_state(postgres.conninfo, session_idx) == ("COMPLETED", completed_at)


async def test_report_completed_session_processed_concurrently_republishes(repo, postgres):
    """같은 이벤트를 다른 인스턴스가 먼저 커밋했다(조회 뒤 기록 0행) → 발행은 한다."""
    user_idx, session_idx, qa = seed_session(postgres.conninfo, ["PENDING"])
    set_qa_completed(postgres.conninfo, qa[0], "90")
    service = report_service(repo, StubLLM())
    event_id = uuid.uuid4()
    first = await service.process(event_id, completed_payload(session_idx, user_idx, 1))

    async def not_yet_processed(event_id, group) -> bool:
        return False  # 다른 인스턴스가 커밋하기 전에 조회했다

    repo.is_processed = not_yet_processed
    again = await service.process(event_id, completed_payload(session_idx, user_idx, 1))
    assert again.outcome == Outcome.REPUBLISH
    assert again.publication == first.publication


async def test_report_generation_failure_leaves_no_partial_state(repo, postgres):
    user_idx, session_idx, qa = seed_session(postgres.conninfo, ["PENDING"])
    set_qa_completed(postgres.conninfo, qa[0], "80")
    llm = StubLLM()
    llm.report_errors = [LLMTimeoutError("t")]
    event_id = uuid.uuid4()
    with pytest.raises(LLMTimeoutError):
        await report_service(repo, llm).process(
            event_id, completed_payload(session_idx, user_idx, 1)
        )
    assert await repo.get_report(session_idx) is None
    assert session_state(postgres.conninfo, session_idx)[0] == "ANALYZING"
    assert processed(postgres.conninfo, event_id) == []


async def test_report_all_skipped_raises_not_ready(repo, postgres):
    user_idx, session_idx, _ = seed_session(postgres.conninfo, ["SKIPPED", "SKIPPED"])
    with pytest.raises(ReportNotReadyError):
        await report_service(repo, StubLLM()).process(
            uuid.uuid4(), completed_payload(session_idx, user_idx, 0)
        )


async def test_report_dead_letter(repo, postgres):
    user_idx, analyzing, _ = seed_session(postgres.conninfo, [])
    service = report_service(repo, StubLLM())

    pub = await service.on_dead_letter(completed_payload(analyzing, user_idx, 0))
    assert pub.status == ReportStatus.FAILED
    assert pub.report_id is None
    assert pub.total_score is None
    assert session_state(postgres.conninfo, analyzing)[0] == "FAILED"

    # 이미 FAILED(Core API 타임아웃)여도 FAILED 발행 정보는 돌려준다
    again = await service.on_dead_letter(completed_payload(analyzing, user_idx, 0))
    assert again.status == ReportStatus.FAILED

    # 리포트 없는 COMPLETED(정상 흐름에선 없음)·IN_PROGRESS·없는 세션은 발행하지 않는다
    _, completed, _ = seed_session(postgres.conninfo, [], session_status="COMPLETED")
    assert await service.on_dead_letter(completed_payload(completed, user_idx, 0)) is None
    assert session_state(postgres.conninfo, completed)[0] == "COMPLETED"
    _, in_progress, _ = seed_session(postgres.conninfo, [], session_status="IN_PROGRESS")
    assert await service.on_dead_letter(completed_payload(in_progress, user_idx, 0)) is None
    assert session_state(postgres.conninfo, in_progress)[0] == "IN_PROGRESS"
    assert await service.on_dead_letter(completed_payload(10**12, user_idx, 0)) is None


async def test_report_dead_letter_after_commit_publishes_completed(repo, postgres):
    """리포트 저장·COMPLETED 커밋 후 발행만 실패해 DLQ로 갔다 → COMPLETED 발행 정보(같은 리포트)."""
    user_idx, session_idx, qa = seed_session(postgres.conninfo, ["PENDING"])
    set_qa_completed(postgres.conninfo, qa[0], "75")
    service = report_service(repo, StubLLM())
    result = await service.process(uuid.uuid4(), completed_payload(session_idx, user_idx, 1))

    pub = await service.on_dead_letter(completed_payload(session_idx, user_idx, 1))
    assert pub == result.publication
    assert pub.status == ReportStatus.COMPLETED
    assert session_state(postgres.conninfo, session_idx)[0] == "COMPLETED"


# --- 직접 채점 취소(리밸런스·종료, AIS-64) -------------------------------------------


@pytest.mark.parametrize(
    ("before", "after_cancel", "waited"),
    [
        ("PENDING", "FAILED", 60.0),  # 60초는 취소 전 첫 시도의 대기. 재전달은 기다리지 않는다
        ("FAILED", "FAILED", 0.0),
        # 인수한 ANALYZING은 다른 Pod가 채점 중일 수 있어 건드리지 않는다(재전달이 60초를 기다린다)
        ("ANALYZING", "ANALYZING", 120.0),
    ],
)
async def test_cancelled_direct_scoring_does_not_delay_redelivery(
    pool, postgres, before, after_cancel, waited
):
    user_idx, session_idx, [qa_idx] = seed_session(postgres.conninfo, [before])
    repo = PgInterviewRepository(pool)
    llm = StubLLM()
    scoring = asyncio.Event()

    async def hang():
        scoring.set()
        await asyncio.Event().wait()

    llm.on_evaluate = hang
    clock = FakeClock()
    service = ReportService(repo, FakeRepository([]), llm, clock=clock, sleep=clock.sleep)
    payload = InterviewCompletedPayload(
        session_id=session_idx,
        user_id=user_idx,
        occupation=Occupation.ICT,
        experience=Experience.NEW,
        total_questions=1,
    )
    event_id = uuid.uuid4()

    task = asyncio.create_task(service.process(event_id, payload))
    await asyncio.wait_for(scoring.wait(), 5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert qa_state(postgres.conninfo, qa_idx)[0] == after_cancel

    result = await service.process(event_id, payload)  # 새 소유자에게 재전달
    assert result.outcome == Outcome.PROCESSED
    assert clock.now == waited


async def test_cancel_right_after_claim_also_returns_item(pool, postgres, monkeypatch):
    user_idx, session_idx, [qa_idx] = seed_session(postgres.conninfo, ["PENDING"])
    repo = PgInterviewRepository(pool)
    claimed = asyncio.Event()

    async def hang(qa_log_idx):
        claimed.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(repo, "get_qa_log_for_scoring", hang)
    service = report_service(repo, StubLLM(), wait=0)
    payload = completed_payload(session_idx, user_idx, 1)
    task = asyncio.create_task(service.process(uuid.uuid4(), payload))
    await asyncio.wait_for(claimed.wait(), 5)
    assert qa_state(postgres.conninfo, qa_idx)[0] == "ANALYZING"
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert qa_state(postgres.conninfo, qa_idx)[0] == "FAILED"

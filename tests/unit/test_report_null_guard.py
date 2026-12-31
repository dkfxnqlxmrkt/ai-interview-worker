"""점수 없는 리포트 저장·COMPLETED 발행 차단 (AIS-67). DB·Kafka·LLM 없음.

report.generated 계약: COMPLETED면 reportId·totalScore가 값, FAILED면 둘 다 null.
"""

import uuid
from decimal import Decimal

import pytest
from pydantic import ValidationError

from app.consumers.events import (
    InterviewCompletedPayload,
    ReportGeneratedPayload,
    ReportStatus,
)
from app.db.interview_repository import (
    IncompleteReportError,
    NewReport,
    ReportRow,
    SessionRow,
    ensure_report_complete,
)
from app.scoring.report_service import ReportService, completed_publication
from app.scoring.results import Outcome
from tests.fakes import FakeRepository

CATEGORY_SCORES = {"expertise": 81.5, "logic": 70.0, "communication": 90.0, "attitude": 88.0}


def new_report(**overrides) -> NewReport:
    values = {
        "session_idx": 1024,
        "total_score": Decimal("85.00"),
        "category_scores": CATEGORY_SCORES,
        "overall_feedback": "총평",
        "strengths": ["강점"],
        "weaknesses": ["약점"],
        **overrides,
    }
    return NewReport(**values)


# --- 저장 가드 -------------------------------------------------------------------


def test_complete_report_passes_guard():
    ensure_report_complete(new_report())


@pytest.mark.parametrize(
    ("overrides", "field"),
    [
        ({"total_score": None}, "total_score"),
        ({"category_scores": None}, "category_scores"),
        ({"category_scores": {**CATEGORY_SCORES, "logic": None}}, "category_scores.logic"),
        (
            {"category_scores": {k: v for k, v in CATEGORY_SCORES.items() if k != "attitude"}},
            "category_scores.attitude",
        ),
        ({"strengths": None}, "strengths"),
        ({"weaknesses": None}, "weaknesses"),
    ],
)
def test_report_with_null_field_is_rejected(overrides, field):
    with pytest.raises(IncompleteReportError, match=field):
        ensure_report_complete(new_report(**overrides))


# --- 발행 가드 -------------------------------------------------------------------


def test_completed_publication_rejects_null_score():
    with pytest.raises(IncompleteReportError):
        completed_publication(42, 1024, ReportRow(idx=305, total_score=None))


def test_completed_publication_with_score():
    pub = completed_publication(42, 1024, ReportRow(idx=305, total_score=Decimal("87.50")))
    assert (pub.status, pub.report_id, pub.total_score) == (ReportStatus.COMPLETED, 305, 87.5)


@pytest.mark.parametrize(
    ("status", "report_id", "total_score"),
    [
        (ReportStatus.COMPLETED, 305, None),
        (ReportStatus.COMPLETED, None, 87.5),
        (ReportStatus.COMPLETED, None, None),
        (ReportStatus.FAILED, 305, None),
        (ReportStatus.FAILED, None, 87.5),
    ],
)
def test_report_generated_payload_enforces_status_fields(status, report_id, total_score):
    with pytest.raises(ValidationError):
        ReportGeneratedPayload(
            session_id=1024,
            user_id=42,
            report_id=report_id,
            total_score=total_score,
            status=status,
        )


# --- ReportService 경로 ----------------------------------------------------------


class NullScoreReportRepo:
    """세션 상태는 고정, get_report는 점수 없는 행을 만났다고 가정(IncompleteReportError)."""

    def __init__(self, status: str, *, processed: bool = False) -> None:
        self.status = status
        self.processed = processed
        self.failed_calls = 0
        self.transactions = 0

    async def is_processed(self, event_id, group):
        return self.processed

    async def get_session(self, session_id):
        return SessionRow(
            idx=session_id, user_idx=42, occupation="ICT", experience="NEW", status=self.status
        )

    async def get_report(self, session_id):
        raise IncompleteReportError(f"report for session {session_id} has null total_score")

    async def fail_session(self, session_id):
        self.failed_calls += 1
        if self.status == "ANALYZING":
            self.status = "FAILED"
            return True
        return False

    def transaction(self):  # pragma: no cover - 가드가 트랜잭션 전에 걸려야 한다
        self.transactions += 1
        raise AssertionError("transaction must not start")


class NoLLM:
    async def generate_report(self, request):  # pragma: no cover
        raise AssertionError("LLM must not be called")

    async def evaluate_answer(self, request):  # pragma: no cover
        raise AssertionError("LLM must not be called")


def payload() -> InterviewCompletedPayload:
    return InterviewCompletedPayload(
        session_id=1024, user_id=42, occupation="ICT", experience="NEW", total_questions=1
    )


@pytest.mark.parametrize(
    ("status", "processed"),
    [
        ("ANALYZING", False),  # 재발행 이벤트: 기존 리포트로 전환·발행만 하는 경로
        ("FAILED", False),
        ("COMPLETED", False),  # 이미 알린 세션의 새 이벤트
        ("COMPLETED", True),  # REPUBLISH
    ],
)
async def test_process_does_not_publish_completed_for_null_score_report(status, processed):
    repo = NullScoreReportRepo(status, processed=processed)
    service = ReportService(repo, FakeRepository([]), NoLLM())
    with pytest.raises(IncompleteReportError):
        await service.process(uuid.uuid4(), payload())
    assert repo.transactions == 0  # processed_events·세션 전환을 커밋하지 않는다
    assert repo.status == status


async def test_dead_letter_publishes_failed_for_analyzing_session():
    repo = NullScoreReportRepo("ANALYZING")
    pub = await ReportService(repo, FakeRepository([]), NoLLM()).on_dead_letter(payload())
    assert pub.status == ReportStatus.FAILED
    assert (pub.report_id, pub.total_score) == (None, None)
    assert repo.status == "FAILED"


async def test_dead_letter_skips_completed_session_with_null_score_report():
    """COMPLETED + 점수 없는 리포트: 리포트 없는 COMPLETED와 같이 발행하지 않는다."""
    repo = NullScoreReportRepo("COMPLETED")
    assert await ReportService(repo, FakeRepository([]), NoLLM()).on_dead_letter(payload()) is None
    assert repo.status == "COMPLETED"


async def test_already_processed_non_completed_session_is_duplicate():
    """이미 처리한 이벤트 + COMPLETED가 아닌 세션: 리포트를 읽지 않고 DUPLICATE (가드 영향 없음)."""
    repo = NullScoreReportRepo("FAILED", processed=True)
    result = await ReportService(repo, FakeRepository([]), NoLLM()).process(uuid.uuid4(), payload())
    assert result.outcome == Outcome.DUPLICATE
    assert result.publication is None

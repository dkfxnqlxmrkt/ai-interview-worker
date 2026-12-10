"""채점·리포트의 판단 로직. I/O가 없어 단위 테스트로 바로 검증한다.

- 문항·세션 상태별 처리 분기
- 레이스 가드: 기다릴 문항, 리포트 워커가 직접 채점할 문항 선택
- 점수 반올림(DECIMAL(5,2)), total_score(문항 점수 평균) 계산
- LLM 요청 구성 (질문·답변은 DB 값, 답변은 길이 제한)
"""

from collections.abc import Iterable, Sequence
from decimal import ROUND_HALF_UP, Decimal
from enum import StrEnum

from app.consumers.events import InvalidEventError
from app.core.enums import Experience, Occupation, QuestionType
from app.db.interview_repository import QaLogForScoring, QaLogRow
from app.llm.base import AnswerEvaluationRequest, ReportItem, ReportRequest
from app.questions.policy import truncate_answer

SCORE_QUANTUM = Decimal("0.01")


class AnalysisStatus(StrEnum):
    PENDING = "PENDING"
    ANALYZING = "ANALYZING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"


class SessionStatus(StrEnum):
    IN_PROGRESS = "IN_PROGRESS"
    ANALYZING = "ANALYZING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


# 레이스 가드: answer.submitted Consumer가 아직 처리 중일 수 있어 잠시 기다리는 문항
WAIT_STATUSES = frozenset({AnalysisStatus.PENDING, AnalysisStatus.ANALYZING})
# 대기 후에도 남으면 리포트 워커가 직접 채점하는 문항 (ANALYZING 인수 포함)
DIRECT_SCORING_STATUSES = frozenset(
    {AnalysisStatus.PENDING, AnalysisStatus.ANALYZING, AnalysisStatus.FAILED}
)
# answer.submitted에서 채점하지 않고 건너뛰는 문항
ANSWER_SKIP_STATUSES = frozenset({AnalysisStatus.COMPLETED, AnalysisStatus.SKIPPED})


class ReportNotReadyError(Exception):
    """리포트를 만들 준비가 안 됐다. 재시도 대상(계약 위반 아님).

    - 채점 완료 문항이 하나도 없다
    - 직접 채점 뒤에도 SKIPPED가 아닌데 COMPLETED가 아닌 문항이 남았다
      (예: 리포트 워커가 인수한 문항을 answer DLQ 훅이 FAILED로 바꿨다).
      리포트에 문항이 빠지지 않게 생성하지 않고, 재시도에서 FAILED 문항을 다시 직접 채점한다.
    """


class SessionStateConflictError(Exception):
    """조건부 갱신 실패로 세션이 기대한 상태가 아니다. 재시도 대상 (트랜잭션은 롤백)."""


# --- 상태 분기 ---------------------------------------------------------------


def should_score_answer(analysis_status: str) -> bool:
    """answer.submitted: COMPLETED·SKIPPED가 아니면 채점한다 (PENDING·ANALYZING·FAILED)."""
    return analysis_status not in ANSWER_SKIP_STATUSES


def validate_report_session(session_status: str) -> None:
    """interview.completed를 받을 수 없는 세션 상태면 계약 위반(InvalidEventError).

    Core API는 IN_PROGRESS → ANALYZING 전환 후에만 이벤트를 발행한다.
    """
    if session_status == SessionStatus.IN_PROGRESS:
        raise InvalidEventError("세션이 아직 IN_PROGRESS다")
    if session_status not in {status.value for status in SessionStatus}:
        raise InvalidEventError(f"알 수 없는 세션 상태: {session_status}")


def needs_republish(session_status: str, has_report: bool) -> bool:
    """이미 처리한 이벤트를 다시 받았을 때 report.generated를 다시 발행할지.

    처리 후 발행 전에 실패했으면 오프셋이 커밋되지 않아 같은 이벤트가 다시 온다.
    리포트 저장과 COMPLETED 전환은 같은 트랜잭션이므로 둘 다 확인되면 재발행한다.
    """
    return has_report and session_status == SessionStatus.COMPLETED


def already_reported(session_status: str, has_report: bool) -> bool:
    """처리를 시작할 때 이미 리포트가 있고 세션이 COMPLETED인지.

    처음 처리하는 이벤트(processed_events에 없음)가 이 상태를 만나면 다른 이벤트가 이미
    리포트를 만들고 알렸으므로 report.generated를 다시 발행하지 않는다(중복 알림 억제).
    세션이 FAILED·ANALYZING이면(타임아웃 복구·Core API 재발행) 전환 후 발행한다.
    """
    return has_report and session_status == SessionStatus.COMPLETED


class DeadLetterAction(StrEnum):
    """interview.completed DLQ 적재 뒤 할 일."""

    PUBLISH_COMPLETED = "PUBLISH_COMPLETED"  # 리포트가 있다 — 발행만 실패한 경우의 알림 보충
    PUBLISH_FAILED = "PUBLISH_FAILED"  # ANALYZING → FAILED 전환했거나 이미 FAILED
    NONE = "NONE"  # 알릴 대상이 아니다(세션 없음·IN_PROGRESS·리포트 없는 COMPLETED)
    RETRY = "RETRY"  # 조건부 갱신 실패 후에도 ANALYZING — 다시 시도한다


def dead_letter_action(
    session_status: str | None, *, failed_now: bool, has_report: bool
) -> DeadLetterAction:
    """interview.completed DLQ 훅의 발행 결정.

    failed_now: 이번 호출에서 ANALYZING → FAILED 조건부 갱신이 1행을 바꿨는지.
    session_status: 갱신 뒤 다시 읽은 상태(없으면 None).
    """
    if failed_now:
        return DeadLetterAction.PUBLISH_FAILED
    if session_status is None or session_status == SessionStatus.IN_PROGRESS:
        return DeadLetterAction.NONE
    if session_status == SessionStatus.COMPLETED:
        return DeadLetterAction.PUBLISH_COMPLETED if has_report else DeadLetterAction.NONE
    if session_status == SessionStatus.FAILED:
        return DeadLetterAction.PUBLISH_FAILED
    if session_status == SessionStatus.ANALYZING:
        return DeadLetterAction.RETRY
    return DeadLetterAction.NONE  # 알 수 없는 상태


# --- 레이스 가드 -------------------------------------------------------------


def _active(items: Iterable[QaLogRow]) -> list[QaLogRow]:
    return [item for item in items if item.analysis_status != AnalysisStatus.SKIPPED]


def waiting_items(items: Iterable[QaLogRow]) -> list[QaLogRow]:
    """SKIPPED를 뺀 문항 중 PENDING·ANALYZING."""
    return [item for item in _active(items) if item.analysis_status in WAIT_STATUSES]


def direct_scoring_targets(items: Iterable[QaLogRow]) -> list[QaLogRow]:
    """대기 후 리포트 워커가 직접 채점할 문항 (PENDING·ANALYZING·FAILED), step 순."""
    targets = [item for item in _active(items) if item.analysis_status in DIRECT_SCORING_STATUSES]
    return sorted(targets, key=lambda item: item.step)


def scored_items(items: Iterable[QaLogRow]) -> list[QaLogRow]:
    """리포트 입력: COMPLETED이고 점수가 있는 문항, step 순."""
    done = [
        item
        for item in items
        if item.analysis_status == AnalysisStatus.COMPLETED and item.score is not None
    ]
    return sorted(done, key=lambda item: item.step)


def unscored_active_items(items: Iterable[QaLogRow]) -> list[QaLogRow]:
    """SKIPPED가 아닌데 리포트 입력에 들어가지 못하는 문항. 있으면 리포트를 만들지 않는다."""
    scored = {item.idx for item in scored_items(items)}
    return [item for item in _active(items) if item.idx not in scored]


# --- 점수 --------------------------------------------------------------------


def to_score_decimal(value: float | Decimal) -> Decimal:
    """0~100 점수를 DECIMAL(5,2)로 (소수 둘째 자리 ROUND_HALF_UP)."""
    decimal = value if isinstance(value, Decimal) else Decimal(str(value))
    if not decimal.is_finite() or not Decimal(0) <= decimal <= Decimal(100):
        raise ValueError(f"score out of range: {value}")
    return decimal.quantize(SCORE_QUANTUM, rounding=ROUND_HALF_UP)


def compute_total_score(scores: Sequence[float | Decimal]) -> Decimal:
    """문항 점수 평균, 소수 둘째 자리 ROUND_HALF_UP. 빈 목록이면 ReportNotReadyError."""
    if not scores:
        raise ReportNotReadyError("채점 완료 문항이 없다")
    values = [value if isinstance(value, Decimal) else Decimal(str(value)) for value in scores]
    return to_score_decimal(sum(values, Decimal(0)) / len(values))


# --- LLM 요청 구성 -----------------------------------------------------------


def build_evaluation_request(row: QaLogForScoring) -> AnswerEvaluationRequest:
    """채점 요청. 질문·답변은 DB 값(이벤트 본문 아님), 답변은 길이 제한, NULL 답변은 무응답."""
    return AnswerEvaluationRequest(
        occupation=Occupation(row.occupation),
        experience=Experience(row.experience),
        question_text=row.question_text,
        answer_text=truncate_answer(row.answer_text or ""),
        ideal_answer=row.ideal_answer,
    )


def build_report_request(
    occupation: str, experience: str, items: Sequence[QaLogRow]
) -> ReportRequest:
    """리포트 요청. items는 scored_items() 결과여야 한다. 비면 ReportNotReadyError."""
    if not items:
        raise ReportNotReadyError("채점 완료 문항이 없다")
    return ReportRequest(
        occupation=Occupation(occupation),
        experience=Experience(experience),
        items=[
            ReportItem(
                step=item.step,
                question_type=QuestionType(item.question_type),
                question_text=item.question_text,
                answer_text=truncate_answer(item.answer_text or ""),
                score=float(item.score),
                feedback=item.ai_feedback or "",
            )
            for item in items
        ],
    )


def score_as_float(value: Decimal | None) -> float | None:
    """report.generated의 totalScore (JSON number)."""
    return None if value is None else float(value)

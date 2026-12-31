"""Kafka 이벤트 본문 스키마 (contracts.md 2장, 3-3 문서 2장).

- 본문은 공통 봉투 {eventId, traceId, eventType, occurredAt, payload}이고 필드는 camelCase다.
- 계약과 다른 메시지(JSON 오류, 필수 필드 누락, eventType 불일치)는 InvalidEventError로 바꾼다.
  재시도해도 성공할 수 없으므로 Consumer는 재시도 없이 바로 DLQ로 보낸다.
"""

import json
import uuid
from datetime import datetime, timedelta, timezone
from enum import StrEnum

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    NonNegativeInt,
    ValidationError,
    field_serializer,
    model_validator,
)
from pydantic.alias_generators import to_camel

from app.core.enums import Experience, Occupation, QuestionType
from app.core.trace import TRACE_ID_PATTERN
from app.llm.base import CategoryScores, EmotionCategory, IntentCategory

KST = timezone(timedelta(hours=9))

TOPIC_ANSWER_SUBMITTED = "answer.submitted"
TOPIC_INTERVIEW_COMPLETED = "interview.completed"
TOPIC_REPORT_GENERATED = "report.generated"
TOPIC_SCORING_REQUESTED = "scoring.requested"
TOPIC_SCORING_FINISHED = "scoring.finished"
TOPIC_REPORT_REQUESTED = "report.requested"
TOPIC_REPORT_FINISHED = "report.finished"
DLQ_SUFFIX = ".dlq"

HEADER_TRACE_ID = "X-Trace-Id"
HEADER_EVENT_ID = "X-Event-Id"
HEADER_RETRY_COUNT = "X-Retry-Count"

# report.generated의 eventId를 원본 이벤트에서 결정적으로 만들기 위한 네임스페이스.
# 같은 원본 이벤트를 다시 처리해 재발행해도 eventId가 같으므로
# 이메일은 알림 서비스의 processed_events가, 화면 알림은 프론트엔드가 SSE id로 중복을 거른다.
REPORT_EVENT_NAMESPACE = uuid.UUID("6f1c2a3e-8a8f-4b55-9a3e-2b7d4c1e0a90")
# scoring.finished·report.finished의 eventId용. 같은 요청의 같은 status 결과는 항상 같은 eventId다
RESULT_EVENT_NAMESPACE = uuid.UUID("b3f0c8d4-52a7-4e0b-8f6d-91c27e5ad318")


class InvalidEventError(Exception):
    """계약과 다른 메시지. 재시도 없이 DLQ로 보낸다. (메시지에 본문 원문을 넣지 않는다)"""


class _CamelModel(BaseModel):
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True, extra="ignore")


class EventType(StrEnum):
    ANSWER_SUBMITTED = "ANSWER_SUBMITTED"
    INTERVIEW_COMPLETED = "INTERVIEW_COMPLETED"
    REPORT_GENERATED = "REPORT_GENERATED"
    SCORING_REQUESTED = "SCORING_REQUESTED"
    SCORING_FINISHED = "SCORING_FINISHED"
    REPORT_REQUESTED = "REPORT_REQUESTED"
    REPORT_FINISHED = "REPORT_FINISHED"


class AnswerSubmittedPayload(_CamelModel):
    session_id: int
    user_id: int
    qa_log_id: int
    step: int
    occupation: Occupation
    experience: Experience
    question_text: str
    answer_text: str  # 빈 문자열은 무응답 (채점 대상)


class InterviewCompletedPayload(_CamelModel):
    session_id: int
    user_id: int
    occupation: Occupation
    experience: Experience
    total_questions: int = Field(ge=0)  # SKIPPED 제외 문항 수


class ReportStatus(StrEnum):
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


class ReportGeneratedPayload(_CamelModel):
    """COMPLETED면 report_id·total_score가 값, FAILED면 둘 다 None (JSON null로 직렬화된다).

    계약(report.generated JSON Schema의 status별 조건)을 어기는 조합은 만들 수 없다(ValueError).
    """

    session_id: int
    user_id: int
    report_id: int | None
    total_score: float | None
    status: ReportStatus

    @model_validator(mode="after")
    def _check_status_fields(self) -> "ReportGeneratedPayload":
        has_values = (self.report_id is not None, self.total_score is not None)
        if self.status == ReportStatus.COMPLETED and has_values != (True, True):
            raise ValueError("COMPLETED report.generated requires reportId and totalScore")
        if self.status == ReportStatus.FAILED and has_values != (False, False):
            raise ValueError("FAILED report.generated requires null reportId and totalScore")
        return self


class ScoringRequestedPayload(_CamelModel):
    session_id: int = Field(ge=1)
    qa_log_id: int = Field(ge=1)
    occupation: Occupation
    experience: Experience
    question_text: str = Field(min_length=1)
    answer_text: str  # 빈 문자열은 무응답 (채점 대상)
    knowledge_id: int | None = Field(ge=1)  # 키는 필수, 근거가 없으면 null


class ReportRequestedItem(_CamelModel):
    step: int = Field(ge=1)
    question_type: QuestionType
    question_text: str = Field(min_length=1)
    answer_text: str
    score: float = Field(ge=0, le=100)
    feedback: str = Field(min_length=1)


class ReportRequestedPayload(_CamelModel):
    session_id: int = Field(ge=1)
    occupation: Occupation
    experience: Experience
    items: list[ReportRequestedItem] = Field(min_length=1)
    # 없는 분류는 0과 같다
    intent_counts: dict[IntentCategory, NonNegativeInt]
    emotion_counts: dict[EmotionCategory, NonNegativeInt]


class ResultStatus(StrEnum):
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


class ScoringFinishedPayload(_CamelModel):
    """FAILED면 결과 값을 넘기지 않는다(모두 null로 직렬화된다). ReportFinishedPayload도 같다."""

    session_id: int
    qa_log_id: int
    request_id: uuid.UUID
    status: ResultStatus
    score: float | None = None
    feedback: str | None = None
    summary: str | None = None
    intents: list[dict[str, str]] | None = None
    emotions: list[dict[str, str]] | None = None


class ReportFinishedPayload(_CamelModel):
    session_id: int
    request_id: uuid.UUID
    status: ResultStatus
    category_scores: CategoryScores | None = None
    overall_feedback: str | None = None
    strengths: list[str] | None = None
    weaknesses: list[str] | None = None


class EventEnvelope[P: BaseModel](_CamelModel):
    event_id: uuid.UUID
    trace_id: str = Field(pattern=TRACE_ID_PATTERN, max_length=64)
    event_type: EventType
    occurred_at: datetime
    payload: P

    @field_serializer("occurred_at")
    def _serialize_occurred_at(self, value: datetime) -> str:
        # 오프셋 포함 ISO-8601, 밀리초 (예: 2026-12-03T11:40:08.123+09:00)
        return value.isoformat(timespec="milliseconds")


def parse_envelope[P: BaseModel](
    raw: bytes | str | None, payload_type: type[P], expected: EventType
) -> EventEnvelope[P]:
    """Kafka 메시지 값을 봉투로 검증한다.

    실패하면 InvalidEventError (원문은 메시지에 넣지 않는다).
    """
    if raw is None:
        raise InvalidEventError("메시지 값이 비어 있다")
    try:
        data = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise InvalidEventError(f"JSON이 아니다: {type(exc).__name__}") from None
    try:
        envelope = EventEnvelope[payload_type].model_validate(data)
    except ValidationError as exc:
        fields = ", ".join(
            f"{'.'.join(str(p) for p in e['loc'])}:{e['type']}"
            for e in exc.errors(include_input=False)
        )
        raise InvalidEventError(f"계약 위반: {fields}") from None
    if envelope.event_type != expected:
        raise InvalidEventError(f"eventType 불일치: {envelope.event_type} != {expected}")
    return envelope


def build_report_generated(
    *,
    source_event_id: uuid.UUID,
    trace_id: str,
    payload: ReportGeneratedPayload,
    now: datetime | None = None,
) -> EventEnvelope[ReportGeneratedPayload]:
    """report.generated 봉투. eventId는 (원본 eventId, status)로 결정적으로 만든다."""
    event_id = uuid.uuid5(REPORT_EVENT_NAMESPACE, f"{source_event_id}:{payload.status.value}")
    occurred_at = (now or datetime.now(KST)).astimezone(KST)
    return EventEnvelope[ReportGeneratedPayload](
        event_id=event_id,
        trace_id=trace_id,
        event_type=EventType.REPORT_GENERATED,
        occurred_at=occurred_at,
        payload=payload,
    )


def build_result[P: ScoringFinishedPayload | ReportFinishedPayload](
    event_type: EventType, trace_id: str, payload: P
) -> EventEnvelope[P]:
    """scoring.finished·report.finished 봉투. eventId는 (요청 eventId, status)로 결정적이다."""
    return EventEnvelope[type(payload)](
        event_id=uuid.uuid5(RESULT_EVENT_NAMESPACE, f"{payload.request_id}:{payload.status}"),
        trace_id=trace_id,
        event_type=event_type,
        occurred_at=datetime.now(KST),
        payload=payload,
    )


def dump_envelope[P: BaseModel](envelope: EventEnvelope[P]) -> bytes:
    """camelCase JSON(UTF-8). occurredAt은 오프셋 포함 ISO-8601, null 필드도 키를 유지한다."""
    return envelope.model_dump_json(by_alias=True).encode("utf-8")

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
)
from pydantic.alias_generators import to_camel

from app.core.enums import Experience, Occupation, QuestionType
from app.core.trace import TRACE_ID_PATTERN
from app.llm.base import CategoryScores, EmotionCategory, IntentCategory

KST = timezone(timedelta(hours=9))

TOPIC_SCORING_REQUESTED = "scoring.requested"
TOPIC_SCORING_FINISHED = "scoring.finished"
TOPIC_REPORT_REQUESTED = "report.requested"
TOPIC_REPORT_FINISHED = "report.finished"
DLQ_SUFFIX = ".dlq"

HEADER_TRACE_ID = "X-Trace-Id"
HEADER_EVENT_ID = "X-Event-Id"
HEADER_RETRY_COUNT = "X-Retry-Count"

# scoring.finished·report.finished의 eventId용. 같은 요청의 같은 status 결과는 항상 같은 eventId다
RESULT_EVENT_NAMESPACE = uuid.UUID("b3f0c8d4-52a7-4e0b-8f6d-91c27e5ad318")


class InvalidEventError(Exception):
    """계약과 다른 메시지. 재시도 없이 DLQ로 보낸다. (메시지에 본문 원문을 넣지 않는다)"""


class _CamelModel(BaseModel):
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True, extra="ignore")


class EventType(StrEnum):
    SCORING_REQUESTED = "SCORING_REQUESTED"
    SCORING_FINISHED = "SCORING_FINISHED"
    REPORT_REQUESTED = "REPORT_REQUESTED"
    REPORT_FINISHED = "REPORT_FINISHED"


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

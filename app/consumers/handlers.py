"""토픽별 처리: 역직렬화·서비스 호출·결과 발행, DLQ 훅.

재시도·DLQ 적재·오프셋 커밋은 `MessageProcessor`/`PartitionedConsumerLoop`가 맡는다.
핸들러는 한 번의 시도만 책임진다.

- scoring.requested·report.requested: `RequestService`가 요청 값만으로 계산한다(DB에 쓰지 않음).
  직접 발행하지 않고 결과 레코드를 돌려준다. 발행이 확인될 때까지 기다리는 일은 `MessageProcessor`가
  한다.
- DLQ 훅은 FAILED 결과를 돌려준다. 계약 위반(INVALID_EVENT)이면 이벤트의 번호를 믿을 수 없어
  결과를 보내지 않는다.
"""

import logging
from enum import StrEnum
from typing import Any, Protocol

from pydantic import BaseModel

from app.consumers.events import (
    TOPIC_REPORT_FINISHED,
    TOPIC_REPORT_REQUESTED,
    TOPIC_SCORING_FINISHED,
    TOPIC_SCORING_REQUESTED,
    EventEnvelope,
    EventType,
    ReportFinishedPayload,
    ReportRequestedPayload,
    ResultStatus,
    ScoringFinishedPayload,
    ScoringRequestedPayload,
    build_result,
    parse_envelope,
)
from app.consumers.records import OutgoingRecord, build_publish_record
from app.scoring.policy import tag_counts
from app.scoring.request_service import RequestService

logger = logging.getLogger(__name__)


class DeadLetterReason(StrEnum):
    """DLQ 적재 사유. 로그 `reason` 필드와 DLQ 훅 분기에 쓴다."""

    INVALID_EVENT = "INVALID_EVENT"  # 역직렬화 실패·계약 위반 (재시도 없음)
    RETRIES_EXHAUSTED = "RETRIES_EXHAUSTED"  # 1s → 2s → 4s 재시도 소진
    BUDGET_EXCEEDED = "BUDGET_EXCEEDED"  # 메시지 처리 예산 초과


class EventHandler[P: BaseModel](Protocol):
    topic: str

    def parse(self, raw: bytes | None) -> EventEnvelope[P]:
        """실패하면 InvalidEventError."""
        ...

    async def handle(self, envelope: EventEnvelope[P]) -> OutgoingRecord | None:
        """한 번 시도. 실패는 예외로(재시도·DLQ 판단은 호출부).

        레코드를 돌려주면 호출부가 발행이 확인된 뒤에만 오프셋을 커밋한다."""
        ...

    async def on_dead_letter(
        self, envelope: EventEnvelope[P], reason: DeadLetterReason
    ) -> OutgoingRecord | None:
        """DLQ 적재 뒤 호출. 멱등적이어야 한다(실패 시 다시 호출될 수 있다).

        반환값의 뜻은 handle과 같다."""
        ...


class ScoringRequestedHandler:
    topic = TOPIC_SCORING_REQUESTED

    def __init__(self, service: RequestService) -> None:
        self._service = service

    def parse(self, raw: bytes | None) -> EventEnvelope[ScoringRequestedPayload]:
        return parse_envelope(raw, ScoringRequestedPayload, EventType.SCORING_REQUESTED)

    async def handle(self, envelope: EventEnvelope[ScoringRequestedPayload]) -> OutgoingRecord:
        values = await self._service.score(envelope.payload)
        logger.info(
            "scoring.requested scored",
            extra={
                "sessionId": envelope.payload.session_id,
                "qaLogId": envelope.payload.qa_log_id,
                "eventId": str(envelope.event_id),
                "score": float(values.score),
                **tag_counts(values),
            },
        )
        return self._result(
            envelope,
            ResultStatus.COMPLETED,
            score=float(values.score),
            feedback=values.ai_feedback,
            summary=values.answer_summary,
            intents=values.answer_intents,
            emotions=values.answer_emotions,
        )

    async def on_dead_letter(
        self, envelope: EventEnvelope[ScoringRequestedPayload], reason: DeadLetterReason
    ) -> OutgoingRecord | None:
        if reason == DeadLetterReason.INVALID_EVENT:
            return None  # 번호를 믿을 수 없다
        return self._result(envelope, ResultStatus.FAILED)

    @staticmethod
    def _result(
        envelope: EventEnvelope[ScoringRequestedPayload], status: ResultStatus, **values: Any
    ) -> OutgoingRecord:
        payload = ScoringFinishedPayload(
            session_id=envelope.payload.session_id,
            qa_log_id=envelope.payload.qa_log_id,
            request_id=envelope.event_id,
            status=status,
            **values,
        )
        return build_publish_record(
            TOPIC_SCORING_FINISHED,
            build_result(EventType.SCORING_FINISHED, envelope.trace_id, payload),
            str(payload.session_id),
        )


class ReportRequestedHandler:
    topic = TOPIC_REPORT_REQUESTED

    def __init__(self, service: RequestService) -> None:
        self._service = service

    def parse(self, raw: bytes | None) -> EventEnvelope[ReportRequestedPayload]:
        return parse_envelope(raw, ReportRequestedPayload, EventType.REPORT_REQUESTED)

    async def handle(self, envelope: EventEnvelope[ReportRequestedPayload]) -> OutgoingRecord:
        result = await self._service.report(envelope.payload)
        logger.info(
            "report.requested generated",
            extra={
                "sessionId": envelope.payload.session_id,
                "eventId": str(envelope.event_id),
                "itemCount": len(envelope.payload.items),
            },
        )
        return self._result(
            envelope,
            ResultStatus.COMPLETED,
            category_scores=result.category_scores,
            overall_feedback=result.overall_feedback,
            strengths=result.strengths,
            weaknesses=result.weaknesses,
        )

    async def on_dead_letter(
        self, envelope: EventEnvelope[ReportRequestedPayload], reason: DeadLetterReason
    ) -> OutgoingRecord | None:
        if reason == DeadLetterReason.INVALID_EVENT:
            return None  # 번호를 믿을 수 없다
        return self._result(envelope, ResultStatus.FAILED)

    @staticmethod
    def _result(
        envelope: EventEnvelope[ReportRequestedPayload], status: ResultStatus, **values: Any
    ) -> OutgoingRecord:
        payload = ReportFinishedPayload(
            session_id=envelope.payload.session_id,
            request_id=envelope.event_id,
            status=status,
            **values,
        )
        return build_publish_record(
            TOPIC_REPORT_FINISHED,
            build_result(EventType.REPORT_FINISHED, envelope.trace_id, payload),
            str(payload.session_id),
        )

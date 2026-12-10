"""토픽별 처리: 역직렬화·서비스 호출·report.generated 발행, DLQ 훅.

재시도·DLQ 적재·오프셋 커밋은 `MessageProcessor`/`PartitionedConsumerLoop`가 맡는다.
핸들러는 한 번의 시도만 책임진다.

- answer.submitted: `AnswerScoringService.process`. 발행 없음.
  DLQ 훅: 문항 PENDING·ANALYZING → FAILED (이벤트 세션의 문항만, 리포트 워커가 직접 채점해 복구).
  계약 위반(INVALID_EVENT)으로 적재됐으면 이벤트 내용을 믿을 수 없어 아무것도 하지 않는다.
- interview.completed: `ReportService.process` — DB 커밋은 서비스 안에서 끝난다.
  publication이 있으면(PROCESSED·REPUBLISH) 그 뒤에 report.generated를 발행한다(커밋 후 발행).
  발행이 실패하면 예외를 그대로 던진다 → 재시도 시 서비스가 REPUBLISH로 발행만 다시 한다.
  DLQ 훅(사유와 무관): 세션 ANALYZING → FAILED + report.generated(FAILED).
  세션이 COMPLETED이고 리포트가 있으면 report.generated(COMPLETED),
  세션 없음·IN_PROGRESS면 발행 없음.
"""

import logging
from enum import StrEnum
from typing import Protocol

from pydantic import BaseModel

from app.consumers.events import (
    TOPIC_ANSWER_SUBMITTED,
    TOPIC_INTERVIEW_COMPLETED,
    AnswerSubmittedPayload,
    EventEnvelope,
    EventType,
    InterviewCompletedPayload,
    parse_envelope,
)
from app.consumers.producer import EventPublisher
from app.scoring.answer_service import AnswerScoringService
from app.scoring.report_service import ReportService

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

    async def handle(self, envelope: EventEnvelope[P]) -> None:
        """한 번 시도. 실패는 예외로(재시도·DLQ 판단은 호출부)."""
        ...

    async def on_dead_letter(self, envelope: EventEnvelope[P], reason: DeadLetterReason) -> None:
        """DLQ 적재 뒤 호출. 멱등적이어야 한다(실패 시 다시 호출될 수 있다)."""
        ...


class AnswerSubmittedHandler:
    topic = TOPIC_ANSWER_SUBMITTED

    def __init__(self, service: AnswerScoringService) -> None:
        self._service = service

    def parse(self, raw: bytes | None) -> EventEnvelope[AnswerSubmittedPayload]:
        return parse_envelope(raw, AnswerSubmittedPayload, EventType.ANSWER_SUBMITTED)

    async def handle(self, envelope: EventEnvelope[AnswerSubmittedPayload]) -> None:
        result = await self._service.process(envelope.event_id, envelope.payload)
        logger.info(
            "answer.submitted handled",
            extra={
                "sessionId": envelope.payload.session_id,
                "qaLogId": result.qa_log_id,
                "eventId": str(envelope.event_id),
                "outcome": result.outcome.value,
            },
        )

    async def on_dead_letter(
        self, envelope: EventEnvelope[AnswerSubmittedPayload], reason: DeadLetterReason
    ) -> None:
        if reason == DeadLetterReason.INVALID_EVENT:
            # 문항·세션이 맞지 않는 이벤트일 수 있다. 다른 문항을 FAILED로 바꾸지 않는다
            logger.info(
                "answer dead letter hook skipped for invalid event",
                extra={
                    "sessionId": envelope.payload.session_id,
                    "qaLogId": envelope.payload.qa_log_id,
                },
            )
            return
        await self._service.on_dead_letter(envelope.payload)


class InterviewCompletedHandler:
    topic = TOPIC_INTERVIEW_COMPLETED

    def __init__(self, service: ReportService, publisher: EventPublisher) -> None:
        self._service = service
        self._publisher = publisher

    def parse(self, raw: bytes | None) -> EventEnvelope[InterviewCompletedPayload]:
        return parse_envelope(raw, InterviewCompletedPayload, EventType.INTERVIEW_COMPLETED)

    async def handle(self, envelope: EventEnvelope[InterviewCompletedPayload]) -> None:
        result = await self._service.process(envelope.event_id, envelope.payload)
        logger.info(
            "interview.completed handled",
            extra={
                "sessionId": result.session_id,
                "eventId": str(envelope.event_id),
                "outcome": result.outcome.value,
            },
        )
        if result.publication is not None:
            # 서비스가 DB 커밋을 끝낸 뒤다. 실패하면 예외 → 오프셋 미커밋 → 재시도(REPUBLISH)
            await self._publisher.publish_report_generated(
                source_event_id=envelope.event_id,
                trace_id=envelope.trace_id,
                payload=result.publication,
            )

    async def on_dead_letter(
        self, envelope: EventEnvelope[InterviewCompletedPayload], reason: DeadLetterReason
    ) -> None:
        publication = await self._service.on_dead_letter(envelope.payload)
        if publication is not None:
            await self._publisher.publish_report_generated(
                source_event_id=envelope.event_id,
                trace_id=envelope.trace_id,
                payload=publication,
            )

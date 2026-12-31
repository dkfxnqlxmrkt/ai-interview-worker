"""Kafka 발행 (report.generated, 채점·리포트 결과, DLQ 적재).

- Producer는 `acks=all`, `enable_idempotence=True` (contracts.md 2장 정합성 정책 1).
  키·값은 bytes로 직접 넘긴다(직렬화기 없음, 타입 헤더 없음).
- `send_and_wait`로 브로커 확인까지 기다린다. 호출부는 발행이 끝난 뒤에 오프셋을 커밋한다.
- 발행 대기에 상한(`send_timeout_seconds`)을 둔다(`send_without_timeout`은 예외).
  브로커 장애로 무한정 붙잡히지 않게 하고,
  시간 초과는 일반 실패로 보고 재시도 흐름으로 넘긴다. 이미 버퍼에 들어간 레코드가 나중에
  전송될 수 있으나 eventId가 결정적이라 중복은 걸러진다(이메일은 알림 서비스의 processed_events,
  화면 알림은 프론트엔드의 SSE id).
"""

import asyncio
import logging
import uuid
from typing import Any, Protocol

from aiokafka import AIOKafkaProducer

from app.consumers.events import ReportGeneratedPayload, build_report_generated
from app.consumers.records import OutgoingRecord, build_report_generated_record
from app.core.config import Settings

logger = logging.getLogger(__name__)

CLIENT_ID = "ai-worker"
DEFAULT_SEND_TIMEOUT_SECONDS = 30.0


class KafkaProducerLike(Protocol):
    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    async def send_and_wait(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        partition: int | None = None,
        timestamp_ms: int | None = None,
        headers: list[tuple[str, bytes]] | None = None,
    ) -> Any: ...


def create_producer(settings: Settings) -> AIOKafkaProducer:
    return AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        client_id=CLIENT_ID,
        acks="all",
        enable_idempotence=True,
    )


class EventPublisher:
    def __init__(
        self,
        producer: KafkaProducerLike,
        *,
        send_timeout_seconds: float = DEFAULT_SEND_TIMEOUT_SECONDS,
    ) -> None:
        self._producer = producer
        self._timeout = send_timeout_seconds

    async def send(self, record: OutgoingRecord) -> None:
        """브로커 확인까지 기다린다. 실패·시간 초과는 예외로 던진다."""
        await asyncio.wait_for(self.send_without_timeout(record), timeout=self._timeout)

    async def send_without_timeout(self, record: OutgoingRecord) -> None:
        """시간 상한 없이 브로커 확인까지 기다린다. 실패하면 예외를 던진다.

        멱등 Producer는 버퍼에 넣은 레코드를 성공할 때까지 스스로 다시 보낸다. 기다리다 끊고
        새로 보내면 같은 결과가 여러 번 나가므로, 확인될 때까지 재시도하는 발행은 이것을 쓴다.
        """
        await self._producer.send_and_wait(
            record.topic,
            value=record.value,
            key=record.key,
            partition=record.partition,
            headers=record.headers,
        )

    async def publish_report_generated(
        self, *, source_event_id: uuid.UUID, trace_id: str, payload: ReportGeneratedPayload
    ) -> uuid.UUID:
        """report.generated 발행. 발행한 eventId(원본 eventId·status로 결정적)를 돌려준다."""
        envelope = build_report_generated(
            source_event_id=source_event_id, trace_id=trace_id, payload=payload
        )
        await self.send(build_report_generated_record(envelope))
        logger.info(
            "report.generated published",
            extra={
                "sessionId": payload.session_id,
                "eventId": str(envelope.event_id),
                "sourceEventId": str(source_event_id),
                "reportId": payload.report_id,
                "status": payload.status.value,
            },
        )
        return envelope.event_id

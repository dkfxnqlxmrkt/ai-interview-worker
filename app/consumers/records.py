"""Kafka 레코드·헤더 구성 (contracts.md 2장 헤더·직렬화). I/O가 없어 단위 테스트로 검증한다.

- 헤더 이름·값은 UTF-8 bytes. 타입 헤더(`__TypeId__`)는 넣지 않는다.
- 발행: 키 `userId`, 헤더 `X-Trace-Id`·`X-Event-Id`(본문 eventId)·`X-Retry-Count: 0`.
- DLQ: `<원본 토픽>.dlq`의 **같은 파티션**에 같은 키·원본 값 그대로, 헤더는 원본 복사 후
  `X-Retry-Count`만 최종 재시도 횟수로 바꾼다.
"""

import json
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol

from pydantic import BaseModel

from app.consumers.events import (
    DLQ_SUFFIX,
    HEADER_EVENT_ID,
    HEADER_RETRY_COUNT,
    HEADER_TRACE_ID,
    TOPIC_REPORT_GENERATED,
    EventEnvelope,
    ReportGeneratedPayload,
    dump_envelope,
)

Headers = list[tuple[str, bytes]]


class IncomingRecord(Protocol):
    """aiokafka `ConsumerRecord`에서 쓰는 필드 (단위 테스트는 가짜 객체를 넣는다)."""

    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None
    headers: Sequence[tuple[str, bytes]]


@dataclass(frozen=True)
class OutgoingRecord:
    topic: str
    value: bytes
    key: bytes | None
    headers: Headers
    partition: int | None = None  # None이면 키로 파티션을 고른다


def dlq_topic(topic: str) -> str:
    return f"{topic}{DLQ_SUFFIX}"


def header_value(headers: Sequence[tuple[str, bytes]] | None, name: str) -> str | None:
    """헤더 값(UTF-8). 같은 이름이 여러 개면 마지막 값. 없거나 디코딩 실패면 None."""
    found: bytes | None = None
    for key, value in headers or ():
        if key.lower() == name.lower():
            found = value
    if found is None:
        return None
    try:
        return found.decode("utf-8")
    except (UnicodeDecodeError, AttributeError):
        return None


def publish_headers(trace_id: str, event_id: uuid.UUID) -> Headers:
    return [
        (HEADER_TRACE_ID, trace_id.encode("utf-8")),
        (HEADER_EVENT_ID, str(event_id).encode("utf-8")),
        (HEADER_RETRY_COUNT, b"0"),
    ]


def dlq_headers(original: Sequence[tuple[str, bytes]] | None, retry_count: int) -> Headers:
    """원본 헤더를 순서대로 복사하고 `X-Retry-Count`만 retry_count로 바꾼다(없으면 추가)."""
    copied = [
        (key, value) for key, value in (original or ()) if key.lower() != HEADER_RETRY_COUNT.lower()
    ]
    copied.append((HEADER_RETRY_COUNT, str(retry_count).encode("utf-8")))
    return copied


def build_dlq_record(record: IncomingRecord, retry_count: int) -> OutgoingRecord:
    # 원본 값이 비어 있어도(tombstone) DLQ에는 빈 값으로 남긴다
    value = b"" if record.value is None else record.value
    return OutgoingRecord(
        topic=dlq_topic(record.topic),
        value=value,
        key=record.key,
        headers=dlq_headers(record.headers, retry_count),
        partition=record.partition,
    )


def build_publish_record[P: BaseModel](
    topic: str, envelope: EventEnvelope[P], key: str
) -> OutgoingRecord:
    return OutgoingRecord(
        topic=topic,
        value=dump_envelope(envelope),
        key=key.encode("utf-8"),
        headers=publish_headers(envelope.trace_id, envelope.event_id),
    )


def build_report_generated_record(
    envelope: EventEnvelope[ReportGeneratedPayload],
) -> OutgoingRecord:
    """report.generated: 키는 userId."""
    return build_publish_record(TOPIC_REPORT_GENERATED, envelope, str(envelope.payload.user_id))


def peek_ids(raw: bytes | None) -> tuple[str | None, int | None]:
    """계약 위반 메시지에서 로그용 (eventId, sessionId)를 가능한 만큼 꺼낸다.

    eventId는 UUID 형식일 때만, sessionId는 정수일 때만 돌려준다(로그 오염 방지).
    """
    if raw is None:
        return None, None
    try:
        data = json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        return None, None
    if not isinstance(data, dict):
        return None, None

    event_id: str | None = None
    raw_event_id = data.get("eventId")
    if isinstance(raw_event_id, str):
        try:
            event_id = str(uuid.UUID(raw_event_id))
        except ValueError:
            event_id = None

    session_id: int | None = None
    payload = data.get("payload")
    if isinstance(payload, dict):
        raw_session_id = payload.get("sessionId")
        if isinstance(raw_session_id, int) and not isinstance(raw_session_id, bool):
            session_id = raw_session_id
    return event_id, session_id

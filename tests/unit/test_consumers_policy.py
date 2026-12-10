"""재시도 판단·Kafka 레코드 구성 (순수 함수)."""

import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime

import pytest

from app.consumers.events import (
    KST,
    InvalidEventError,
    ReportGeneratedPayload,
    ReportStatus,
    build_report_generated,
)
from app.consumers.records import (
    build_dlq_record,
    build_report_generated_record,
    dlq_headers,
    dlq_topic,
    header_value,
    peek_ids,
    publish_headers,
)
from app.consumers.retry import (
    RetryPolicy,
    budget_remaining,
    capped_backoff,
    is_retryable,
    should_dead_letter,
)
from app.llm.base import LLMTimeoutError

# --- 재시도 -------------------------------------------------------------------


def test_default_policy_backoff_is_1_2_4():
    assert RetryPolicy().delays() == [1.0, 2.0, 4.0]


def test_policy_from_custom_values():
    policy = RetryPolicy(initial_seconds=0.5, multiplier=3, max_retries=2)
    assert policy.delays() == [0.5, 1.5]
    assert RetryPolicy(max_retries=0).delays() == []


def test_policy_rejects_invalid_values():
    with pytest.raises(ValueError):
        RetryPolicy(initial_seconds=-1)
    with pytest.raises(ValueError):
        RetryPolicy(multiplier=0.5)
    with pytest.raises(ValueError):
        RetryPolicy().delay(0)


def test_retryable_classification():
    assert not is_retryable(InvalidEventError("x"))
    assert is_retryable(LLMTimeoutError("x"))
    assert is_retryable(RuntimeError("db down"))


@pytest.mark.parametrize(
    ("exc", "retries_done", "expected"),
    [
        (InvalidEventError("x"), 0, True),  # 계약 위반은 즉시 DLQ
        (RuntimeError("x"), 0, False),
        (RuntimeError("x"), 2, False),
        (RuntimeError("x"), 3, True),  # 재시도 3회 소진
    ],
)
def test_should_dead_letter(exc, retries_done, expected):
    assert should_dead_letter(exc, retries_done, RetryPolicy()) is expected


def test_budget_remaining():
    assert budget_remaining(480, started=100, now=100) == 480
    assert budget_remaining(480, started=100, now=500) == 80
    assert budget_remaining(480, started=100, now=580) == 0
    assert budget_remaining(480, started=100, now=900) == 0  # 음수는 0
    assert budget_remaining(float("inf"), started=0, now=10**9) == float("inf")


def test_capped_backoff():
    assert capped_backoff(0) == 0.0
    assert [capped_backoff(n) for n in range(1, 8)] == [1, 2, 4, 8, 16, 30, 30]
    assert capped_backoff(3, initial=0.1, maximum=0.3) == pytest.approx(0.3)


# --- 레코드·헤더 ---------------------------------------------------------------


@dataclass
class Record:
    topic: str = "interview.completed"
    partition: int = 2
    offset: int = 41
    key: bytes | None = b"1024"
    value: bytes | None = b'{"eventId": "x"}'
    headers: list = field(default_factory=list)


def test_dlq_topic_name():
    assert dlq_topic("answer.submitted") == "answer.submitted.dlq"


def test_header_value_is_case_insensitive_and_takes_last():
    headers = [("x-trace-id", b"a"), ("X-Trace-Id", b"b"), ("other", b"c")]
    assert header_value(headers, "X-Trace-Id") == "b"
    assert header_value(headers, "missing") is None
    assert header_value(None, "X-Trace-Id") is None
    assert header_value([("X-Trace-Id", b"\xff")], "X-Trace-Id") is None


def test_publish_headers_are_utf8_bytes():
    event_id = uuid.uuid4()
    assert publish_headers("trace-1", event_id) == [
        ("X-Trace-Id", b"trace-1"),
        ("X-Event-Id", str(event_id).encode()),
        ("X-Retry-Count", b"0"),
    ]


def test_dlq_headers_copy_original_and_replace_retry_count():
    original = [("X-Trace-Id", b"t"), ("X-Retry-Count", b"0"), ("X-Event-Id", b"e")]
    assert dlq_headers(original, 3) == [
        ("X-Trace-Id", b"t"),
        ("X-Event-Id", b"e"),
        ("X-Retry-Count", b"3"),
    ]
    assert dlq_headers(None, 0) == [("X-Retry-Count", b"0")]


def test_dlq_record_keeps_partition_key_and_value():
    record = Record(headers=[("X-Trace-Id", b"t"), ("X-Retry-Count", b"0")])
    dlq = build_dlq_record(record, 3)
    assert dlq.topic == "interview.completed.dlq"
    assert dlq.partition == 2
    assert dlq.key == b"1024"
    assert dlq.value == record.value
    assert dlq.headers == [("X-Trace-Id", b"t"), ("X-Retry-Count", b"3")]
    # 원본 헤더는 바꾸지 않는다
    assert record.headers == [("X-Trace-Id", b"t"), ("X-Retry-Count", b"0")]


def test_dlq_record_for_empty_value():
    dlq = build_dlq_record(Record(value=None, key=None), 0)
    assert dlq.value == b""
    assert dlq.key is None


def test_report_generated_record_key_is_user_id():
    source = uuid.uuid4()
    envelope = build_report_generated(
        source_event_id=source,
        trace_id="trace-9",
        payload=ReportGeneratedPayload(
            session_id=1024,
            user_id=77,
            report_id=None,
            total_score=None,
            status=ReportStatus.FAILED,
        ),
        now=datetime(2026, 12, 3, 11, 40, 8, 123000, tzinfo=KST),
    )
    record = build_report_generated_record(envelope)
    assert record.topic == "report.generated"
    assert record.key == b"77"
    assert record.partition is None
    assert record.headers == publish_headers("trace-9", envelope.event_id)
    body = json.loads(record.value)
    assert body["eventId"] == str(envelope.event_id)
    assert body["eventType"] == "REPORT_GENERATED"
    assert body["occurredAt"] == "2026-12-03T11:40:08.123+09:00"
    assert body["payload"] == {
        "sessionId": 1024,
        "userId": 77,
        "reportId": None,
        "totalScore": None,
        "status": "FAILED",
    }


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (None, (None, None)),
        (b"{broken", (None, None)),
        (b"[1, 2]", (None, None)),
        (b'{"eventId": "not-a-uuid", "payload": {"sessionId": "12"}}', (None, None)),
        (b'{"payload": {"sessionId": true}}', (None, None)),
        (
            b'{"eventId": "6f1c2a3e-8a8f-4b55-9a3e-2b7d4c1e0a90", "payload": {"sessionId": 12}}',
            ("6f1c2a3e-8a8f-4b55-9a3e-2b7d4c1e0a90", 12),
        ),
    ],
)
def test_peek_ids(raw, expected):
    assert peek_ids(raw) == expected

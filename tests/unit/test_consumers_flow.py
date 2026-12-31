"""Consumer 처리 흐름: 핸들러·MessageProcessor·PartitionedConsumerLoop·KafkaRuntime.

aiokafka Consumer·Producer와 서비스는 가짜 객체로 바꾸고, 호출 순서를 `events` 목록에 남겨
"DB 커밋(서비스) → 발행 → 오프셋 커밋" 순서와 실패 시 커밋하지 않는 것을 확인한다.
"""

import asyncio
import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime

import pytest
from aiokafka import TopicPartition
from aiokafka.errors import CommitFailedError, KafkaConnectionError

from app.consumers.events import (
    KST,
    EventEnvelope,
    EventType,
    InterviewCompletedPayload,
    InvalidEventError,
    ReportGeneratedPayload,
    ReportStatus,
    build_report_generated,
    dump_envelope,
    parse_envelope,
)
from app.consumers.handlers import (
    AnswerSubmittedHandler,
    DeadLetterReason,
    InterviewCompletedHandler,
)
from app.consumers.processor import Disposition, MessageProcessor
from app.consumers.producer import EventPublisher
from app.consumers.retry import RetryPolicy
from app.consumers.runner import ConsumerWorker, PartitionedConsumerLoop
from app.consumers.runtime import KafkaRuntime, build_kafka_runtime
from app.core.config import Settings
from app.core.trace import get_trace_id
from app.llm.base import LLMTimeoutError
from app.llm.fake import FakeLLMAdapter
from app.scoring.request_service import RequestService
from app.scoring.results import AnswerScoringResult, Outcome, ReportProcessingResult
from tests.fakes import FakeRepository

TOPIC = "interview.completed"
TP = TopicPartition(TOPIC, 1)


# --- 가짜 객체 -----------------------------------------------------------------


@dataclass
class Record:
    value: bytes | None
    offset: int = 10
    topic: str = TOPIC
    partition: int = 1
    key: bytes | None = b"1024"
    headers: list = field(
        default_factory=lambda: [("X-Trace-Id", b"trace-h"), ("X-Retry-Count", b"0")]
    )


class FakeProducer:
    def __init__(self, events: list, *, fail_times: int = 0, fail_topics: tuple = ()) -> None:
        self.events = events
        self.fail_times = fail_times
        self.fail_topics = fail_topics
        self.sent: list[dict] = []
        self.started = False
        self.stopped = False
        self.start_failures = 0

    async def start(self) -> None:
        if self.start_failures:
            self.start_failures -= 1
            raise KafkaConnectionError("down")
        self.started = True

    async def stop(self) -> None:
        self.stopped = True

    async def send_and_wait(self, topic, value=None, key=None, partition=None, headers=None):
        if self.fail_times or topic in self.fail_topics:
            if self.fail_times:
                self.fail_times -= 1
            self.events.append(("send_failed", topic))
            raise KafkaConnectionError("broker down")
        self.sent.append(
            {"topic": topic, "value": value, "key": key, "partition": partition, "headers": headers}
        )
        self.events.append(("send", topic))


class FakeReportService:
    def __init__(self, events: list, *, errors=(), outcome=Outcome.PROCESSED, dead=True) -> None:
        self.events = events
        self.errors = list(errors)
        self.outcome = outcome
        self.dead = dead
        self.calls = 0
        self.dead_calls = 0
        self.trace_ids: list[str | None] = []

    async def process(self, event_id, payload):
        self.calls += 1
        self.trace_ids.append(get_trace_id())
        if self.errors:
            self.events.append(("process_failed", self.calls))
            raise self.errors.pop(0)
        self.events.append(("db_commit", self.calls))
        publication = None
        if self.outcome in (Outcome.PROCESSED, Outcome.REPUBLISH):
            publication = ReportGeneratedPayload(
                session_id=payload.session_id,
                user_id=payload.user_id,
                report_id=5,
                total_score=81.25,
                status=ReportStatus.COMPLETED,
            )
        return ReportProcessingResult(self.outcome, payload.session_id, publication)

    async def on_dead_letter(self, payload):
        self.dead_calls += 1
        self.events.append(("dead_hook", payload.session_id))
        if not self.dead:
            return None
        return ReportGeneratedPayload(
            session_id=payload.session_id,
            user_id=payload.user_id,
            report_id=None,
            total_score=None,
            status=ReportStatus.FAILED,
        )


class FakeAnswerService:
    def __init__(self, *, errors=()) -> None:
        self.calls = 0
        self.errors = list(errors)
        self.dead: list = []

    async def process(self, event_id, payload):
        self.calls += 1
        if self.errors:
            raise self.errors.pop(0)
        return AnswerScoringResult(Outcome.PROCESSED, payload.qa_log_id)

    async def on_dead_letter(self, payload):
        self.dead.append(payload.qa_log_id)
        return True


class FakeConsumer:
    def __init__(self, events: list, batches=()) -> None:
        self.events = events
        self.batches = list(batches)
        self.paused: set = set()
        self.commits: list[dict] = []
        self.seeks: list[tuple] = []
        self.resumed: list = []
        self.commit_error: Exception | None = None
        self.subscribed = None
        self.started = False
        self.stopped = False
        self.start_error: Exception | None = None

    def subscribe(self, topics=(), *, listener=None):
        self.subscribed = (list(topics), listener)

    async def start(self):
        if self.start_error is not None:
            error, self.start_error = self.start_error, None
            raise error
        self.started = True

    async def stop(self):
        self.stopped = True

    async def getmany(self, *partitions, timeout_ms=0, max_records=None):
        await asyncio.sleep(0)
        if self.batches:
            return self.batches.pop(0)
        await asyncio.sleep(timeout_ms / 1000)
        return {}

    def pause(self, *tps):
        self.paused.update(tps)
        self.events.append(("pause", tps[0].partition))

    def resume(self, *tps):
        self.paused.difference_update(tps)
        self.resumed.extend(tps)
        self.events.append(("resume", tps[0].partition))

    def seek(self, tp, offset):
        self.seeks.append((tp, offset))
        self.events.append(("seek", offset))

    async def commit(self, offsets=None):
        if self.commit_error is not None:
            raise self.commit_error
        self.commits.append(dict(offsets))
        for tp, offset in offsets.items():
            self.events.append(("commit", tp.partition, offset))


async def no_sleep(seconds: float) -> None:
    await asyncio.sleep(0)


class RecordingSleep:
    def __init__(self) -> None:
        self.delays: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.delays.append(seconds)
        await asyncio.sleep(0)


def completed_value(event_id: uuid.UUID | None = None, trace_id: str = "trace-body") -> bytes:
    envelope = EventEnvelope[InterviewCompletedPayload](
        event_id=event_id or uuid.uuid4(),
        trace_id=trace_id,
        event_type=EventType.INTERVIEW_COMPLETED,
        occurred_at=datetime(2026, 12, 3, 11, 40, tzinfo=KST),
        payload=InterviewCompletedPayload(
            session_id=1024, user_id=77, occupation="ICT", experience="NEW", total_questions=3
        ),
    )
    return dump_envelope(envelope)


def answer_value() -> bytes:
    return json.dumps(
        {
            "eventId": str(uuid.uuid4()),
            "traceId": "trace-a",
            "eventType": "ANSWER_SUBMITTED",
            "occurredAt": "2026-12-03T11:40:08.123+09:00",
            "payload": {
                "sessionId": 1024,
                "userId": 77,
                "qaLogId": 5,
                "step": 1,
                "occupation": "ICT",
                "experience": "NEW",
                "questionText": "q",
                "answerText": "a",
            },
        }
    ).encode()


def report_processor(service, producer, sleep=no_sleep, policy=None, **kwargs) -> MessageProcessor:
    publisher = EventPublisher(producer, send_timeout_seconds=1)
    handler = InterviewCompletedHandler(service, publisher)
    return MessageProcessor(handler, publisher, policy or RetryPolicy(), sleep=sleep, **kwargs)


class FakeClock:
    """처리 예산 판단용 가짜 시계. sleep도 시계를 앞으로 돌린다."""

    def __init__(self) -> None:
        self.now = 0.0
        self.delays: list[float] = []

    def __call__(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.delays.append(seconds)
        self.now += seconds
        await asyncio.sleep(0)


class SlowFailingReportService(FakeReportService):
    """시도마다 시계를 attempt_seconds만큼 돌리고 실패한다."""

    def __init__(self, events: list, clock: FakeClock, attempt_seconds: float) -> None:
        super().__init__(events)
        self.clock = clock
        self.attempt_seconds = attempt_seconds

    async def process(self, event_id, payload):
        self.calls += 1
        self.clock.now += self.attempt_seconds
        self.events.append(("process_failed", self.calls))
        raise LLMTimeoutError("slow")


class HangingReportService(FakeReportService):
    """취소될 때까지 기다린다. 취소되면 기록을 남긴다."""

    def __init__(self, events: list) -> None:
        super().__init__(events)
        self.cancelled = 0
        self.entered = asyncio.Event()

    async def process(self, event_id, payload):
        self.calls += 1
        self.entered.set()
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            self.cancelled += 1
            raise


# --- 핸들러 --------------------------------------------------------------------


async def test_report_handler_publishes_after_service_commit():
    events: list = []
    producer = FakeProducer(events)
    service = FakeReportService(events)
    event_id = uuid.uuid4()
    handler = InterviewCompletedHandler(service, EventPublisher(producer))

    await handler.handle(handler.parse(completed_value(event_id)))

    assert events == [("db_commit", 1), ("send", "report.generated")]
    sent = producer.sent[0]
    assert sent["key"] == b"77"
    expected_id = build_report_generated(
        source_event_id=event_id,
        trace_id="trace-body",
        payload=ReportGeneratedPayload(
            session_id=1024, user_id=77, report_id=5, total_score=81.25, status="COMPLETED"
        ),
    ).event_id
    assert dict(sent["headers"]) == {
        "X-Trace-Id": b"trace-body",
        "X-Event-Id": str(expected_id).encode(),
        "X-Retry-Count": b"0",
    }
    body = json.loads(sent["value"])
    assert body["payload"]["status"] == "COMPLETED"
    assert body["payload"]["reportId"] == 5


@pytest.mark.parametrize("outcome", [Outcome.DUPLICATE, Outcome.SKIPPED])
async def test_report_handler_does_not_publish_without_publication(outcome):
    events: list = []
    producer = FakeProducer(events)
    handler = InterviewCompletedHandler(
        FakeReportService(events, outcome=outcome), EventPublisher(producer)
    )
    await handler.handle(handler.parse(completed_value()))
    assert producer.sent == []


async def test_report_handler_dead_letter_publishes_failed():
    events: list = []
    producer = FakeProducer(events)
    handler = InterviewCompletedHandler(FakeReportService(events), EventPublisher(producer))
    await handler.on_dead_letter(
        handler.parse(completed_value()), DeadLetterReason.RETRIES_EXHAUSTED
    )
    body = json.loads(producer.sent[0]["value"])
    assert body["payload"] == {
        "sessionId": 1024,
        "userId": 77,
        "reportId": None,
        "totalScore": None,
        "status": "FAILED",
    }


async def test_report_handler_dead_letter_skips_publish_when_already_completed():
    events: list = []
    producer = FakeProducer(events)
    handler = InterviewCompletedHandler(
        FakeReportService(events, dead=False), EventPublisher(producer)
    )
    await handler.on_dead_letter(
        handler.parse(completed_value()), DeadLetterReason.RETRIES_EXHAUSTED
    )
    assert producer.sent == []


async def test_report_handler_dead_letter_publishes_completed_from_service():
    """서비스가 COMPLETED 발행 정보를 돌려주면(커밋 후 발행만 실패) 그대로 발행한다.
    eventId는 정상 경로와 같은 (원본 eventId, COMPLETED) 기반이다."""
    events: list = []
    producer = FakeProducer(events)
    service = FakeReportService(events)
    completed = ReportGeneratedPayload(
        session_id=1024, user_id=77, report_id=5, total_score=81.25, status="COMPLETED"
    )

    async def on_dead_letter(payload):
        return completed

    service.on_dead_letter = on_dead_letter
    handler = InterviewCompletedHandler(service, EventPublisher(producer))
    event_id = uuid.uuid4()
    await handler.on_dead_letter(
        handler.parse(completed_value(event_id)), DeadLetterReason.RETRIES_EXHAUSTED
    )
    body = json.loads(producer.sent[0]["value"])
    assert body["payload"]["status"] == "COMPLETED"
    expected = build_report_generated(
        source_event_id=event_id, trace_id="trace-body", payload=completed
    ).event_id
    assert body["eventId"] == str(expected)


async def test_answer_handler_calls_service_and_dead_letter_hook():
    service = FakeAnswerService()
    handler = AnswerSubmittedHandler(service)
    envelope = handler.parse(answer_value())
    await handler.handle(envelope)
    await handler.on_dead_letter(envelope, DeadLetterReason.RETRIES_EXHAUSTED)
    await handler.on_dead_letter(envelope, DeadLetterReason.BUDGET_EXCEEDED)
    assert service.calls == 1
    assert service.dead == [5, 5]


async def test_answer_handler_skips_dead_letter_hook_for_invalid_event():
    service = FakeAnswerService()
    handler = AnswerSubmittedHandler(service)
    await handler.on_dead_letter(handler.parse(answer_value()), DeadLetterReason.INVALID_EVENT)
    assert service.dead == []


# --- MessageProcessor -------------------------------------------------------------


async def test_processor_success_binds_header_trace_id_and_restores():
    events: list = []
    service = FakeReportService(events)
    processor = report_processor(service, FakeProducer(events))
    before = get_trace_id()

    assert await processor.process(Record(completed_value())) is Disposition.COMMIT

    assert service.trace_ids == ["trace-h"]
    assert get_trace_id() == before


async def test_processor_uses_body_trace_id_without_header():
    events: list = []
    service = FakeReportService(events)
    processor = report_processor(service, FakeProducer(events))
    await processor.process(Record(completed_value(trace_id="body-trace"), headers=[]))
    assert service.trace_ids == ["body-trace"]


@pytest.mark.parametrize("header", [b"trace.h", b"a" * 65, b"  "], ids=["점", "65자", "공백"])
async def test_processor_uses_body_trace_id_when_header_trace_id_invalid(header):
    events: list = []
    service = FakeReportService(events)
    processor = report_processor(service, FakeProducer(events))
    record = Record(completed_value(trace_id="body-trace"), headers=[("X-Trace-Id", header)])
    await processor.process(record)
    assert service.trace_ids == ["body-trace"]


async def test_processor_retries_with_backoff_then_succeeds():
    events: list = []
    sleep = RecordingSleep()
    service = FakeReportService(events, errors=[LLMTimeoutError("t"), RuntimeError("db")])
    producer = FakeProducer(events)
    processor = report_processor(service, producer, sleep=sleep)

    assert await processor.process(Record(completed_value())) is Disposition.COMMIT

    assert sleep.delays == [1.0, 2.0]
    assert service.calls == 3
    assert [e for e in events if e[0] == "send"] == [("send", "report.generated")]


async def test_processor_retries_exhausted_sends_dlq_same_partition_then_hook():
    events: list = []
    sleep = RecordingSleep()
    service = FakeReportService(events, errors=[LLMTimeoutError("t")] * 4)
    producer = FakeProducer(events)
    processor = report_processor(service, producer, sleep=sleep)
    record = Record(completed_value(), offset=41)

    assert await processor.process(record) is Disposition.COMMIT

    assert service.calls == 4  # 첫 시도 + 재시도 3회
    assert sleep.delays == [1.0, 2.0, 4.0]
    dlq = producer.sent[0]
    assert dlq["topic"] == "interview.completed.dlq"
    assert dlq["partition"] == 1
    assert dlq["key"] == b"1024"
    assert dlq["value"] == record.value
    assert dlq["headers"] == [("X-Trace-Id", b"trace-h"), ("X-Retry-Count", b"3")]
    # DLQ 적재 → 훅(세션 FAILED) → FAILED 발행 순서
    assert events[-3:] == [
        ("send", "interview.completed.dlq"),
        ("dead_hook", 1024),
        ("send", "report.generated"),
    ]
    failed = json.loads(producer.sent[1]["value"])
    assert failed["payload"]["status"] == "FAILED"


async def test_processor_invalid_json_goes_to_dlq_without_retry(caplog):
    events: list = []
    sleep = RecordingSleep()
    service = FakeReportService(events)
    producer = FakeProducer(events)
    processor = report_processor(service, producer, sleep=sleep)

    with caplog.at_level("ERROR", logger="app.consumers.processor"):
        assert await processor.process(Record(b"{not json")) is Disposition.COMMIT

    assert service.calls == 0
    assert service.dead_calls == 0  # 파싱 불가 → 훅 없음
    assert sleep.delays == []
    assert producer.sent[0]["headers"][-1] == ("X-Retry-Count", b"0")
    assert producer.sent[0]["value"] == b"{not json"
    dlq_logs = [r for r in caplog.records if getattr(r, "dlqTopic", None)]
    assert len(dlq_logs) == 1
    assert dlq_logs[0].dlqTopic == "interview.completed.dlq"
    assert dlq_logs[0].errorType == "InvalidEventError"
    assert dlq_logs[0].levelname == "ERROR"


@pytest.mark.parametrize(
    "trace_id", ["a" * 65, "trace.id", "trace_id", ""], ids=["65자", "점", "밑줄", "빈값"]
)
async def test_processor_invalid_body_trace_id_goes_to_dlq_without_retry(trace_id):
    """본문 traceId가 `^[A-Za-z0-9-]{1,64}$`를 어기면 계약 위반 → 재시도 없이 DLQ (4-2 1-1)."""
    events: list = []
    sleep = RecordingSleep()
    service = FakeReportService(events)
    producer = FakeProducer(events)
    processor = report_processor(service, producer, sleep=sleep)
    value = json.loads(completed_value())
    value["traceId"] = trace_id
    raw = json.dumps(value).encode()

    assert await processor.process(Record(raw)) is Disposition.COMMIT

    assert service.calls == 0
    assert sleep.delays == []
    assert producer.sent[0]["topic"] == "interview.completed.dlq"
    assert producer.sent[0]["headers"][-1] == ("X-Retry-Count", b"0")


def test_body_trace_id_accepts_64_chars():
    value = json.loads(completed_value())
    value["traceId"] = "A-9" + "a" * 61
    envelope = parse_envelope(
        json.dumps(value), InterviewCompletedPayload, EventType.INTERVIEW_COMPLETED
    )
    assert envelope.trace_id == value["traceId"]


async def test_processor_contract_violation_from_service_skips_retry():
    events: list = []
    sleep = RecordingSleep()
    service = FakeReportService(events, errors=[InvalidEventError("no session")])
    producer = FakeProducer(events)
    processor = report_processor(service, producer, sleep=sleep)

    assert await processor.process(Record(completed_value())) is Disposition.COMMIT

    assert service.calls == 1
    assert sleep.delays == []
    assert producer.sent[0]["headers"][-1] == ("X-Retry-Count", b"0")
    assert service.dead_calls == 1


async def test_processor_publish_failure_is_retried_not_committed_early():
    """발행 실패 → 재시도. 서비스는 다시 호출된다(REPUBLISH 경로)."""
    events: list = []
    service = FakeReportService(events)
    producer = FakeProducer(events, fail_times=1)
    processor = report_processor(service, producer)

    assert await processor.process(Record(completed_value())) is Disposition.COMMIT
    assert events == [
        ("db_commit", 1),
        ("send_failed", "report.generated"),
        ("db_commit", 2),
        ("send", "report.generated"),
    ]


async def test_processor_dlq_publish_failure_requests_redelivery(caplog):
    events: list = []
    service = FakeReportService(events, errors=[InvalidEventError("x")])
    producer = FakeProducer(events, fail_topics=("interview.completed.dlq",))
    processor = report_processor(service, producer)

    with caplog.at_level("ERROR", logger="app.consumers.processor"):
        assert await processor.process(Record(completed_value())) is Disposition.REDELIVER

    assert service.dead_calls == 0  # 적재 실패면 훅도 부르지 않는다
    assert not [r for r in caplog.records if getattr(r, "dlqTopic", None)]


async def test_processor_dead_letter_hook_is_retried_then_given_up():
    events: list = []
    sleep = RecordingSleep()
    service = FakeReportService(events, errors=[InvalidEventError("x")])
    producer = FakeProducer(events, fail_topics=("report.generated",))
    processor = report_processor(service, producer, sleep=sleep)

    assert await processor.process(Record(completed_value())) is Disposition.COMMIT
    assert service.dead_calls == 4
    assert sleep.delays == [1.0, 2.0, 4.0]


async def test_processor_logs_do_not_contain_answer_text(caplog):
    events: list = []
    service = FakeReportService(events, errors=[RuntimeError("secret answer text")] * 4)
    processor = report_processor(service, FakeProducer(events))
    with caplog.at_level("DEBUG"):
        await processor.process(Record(completed_value()))
    assert "secret answer text" not in caplog.text


def answer_processor(service, producer, sleep=no_sleep, **kwargs) -> MessageProcessor:
    publisher = EventPublisher(producer, send_timeout_seconds=1)
    return MessageProcessor(
        AnswerSubmittedHandler(service), publisher, RetryPolicy(), sleep=sleep, **kwargs
    )


async def test_processor_answer_contract_violation_skips_dead_letter_hook(caplog):
    """answer.submitted 계약 위반(예: 문항 세션 불일치) → DLQ, 문항 FAILED 훅은 부르지 않는다."""
    events: list = []
    service = FakeAnswerService(errors=[InvalidEventError("session mismatch")])
    producer = FakeProducer(events)
    record = Record(answer_value(), topic="answer.submitted")

    with caplog.at_level("ERROR", logger="app.consumers.processor"):
        assert await answer_processor(service, producer).process(record) is Disposition.COMMIT

    assert producer.sent[0]["topic"] == "answer.submitted.dlq"
    assert service.dead == []
    [dlq_log] = [r for r in caplog.records if getattr(r, "dlqTopic", None)]
    assert dlq_log.reason == "INVALID_EVENT"


async def test_processor_answer_retries_exhausted_runs_dead_letter_hook():
    events: list = []
    service = FakeAnswerService(errors=[LLMTimeoutError("t")] * 4)
    producer = FakeProducer(events)
    record = Record(answer_value(), topic="answer.submitted")

    assert await answer_processor(service, producer).process(record) is Disposition.COMMIT

    assert service.calls == 4
    assert producer.sent[0]["headers"][-1] == ("X-Retry-Count", b"3")
    assert service.dead == [5]


async def test_processor_budget_stops_retries_and_sends_actual_retry_count(caplog):
    """시도마다 200초 → 0s 시작, 200s 실패(재시도 1), 401s 실패(재시도 2), 603s 실패 →
    예산 480초를 넘었으므로 세 번째 재시도 없이 DLQ, X-Retry-Count는 실제 재시도 횟수 2."""
    events: list = []
    clock = FakeClock()
    service = SlowFailingReportService(events, clock, attempt_seconds=200)
    producer = FakeProducer(events)
    processor = report_processor(
        service, producer, sleep=clock.sleep, budget_seconds=480, clock=clock
    )

    with caplog.at_level("WARNING", logger="app.consumers.processor"):
        assert await processor.process(Record(completed_value())) is Disposition.COMMIT

    assert service.calls == 3
    assert clock.delays == [1.0, 2.0]
    dlq = producer.sent[0]
    assert dlq["topic"] == "interview.completed.dlq"
    assert dlq["headers"][-1] == ("X-Retry-Count", b"2")
    assert service.dead_calls == 1  # 예산 초과도 DLQ 훅(세션 FAILED)을 부른다
    [dlq_log] = [r for r in caplog.records if getattr(r, "dlqTopic", None)]
    assert dlq_log.reason == "BUDGET_EXCEEDED"
    assert dlq_log.retryCount == 2


async def test_processor_budget_skips_retry_when_backoff_would_exceed_budget():
    """첫 시도가 9.5초 걸렸고 예산 10초 → 1초 대기 뒤엔 예산이 없다 → 기다리지 않고 DLQ(0회)."""
    events: list = []
    clock = FakeClock()
    service = SlowFailingReportService(events, clock, attempt_seconds=9.5)
    producer = FakeProducer(events)
    processor = report_processor(
        service, producer, sleep=clock.sleep, budget_seconds=10, clock=clock
    )

    assert await processor.process(Record(completed_value())) is Disposition.COMMIT

    assert service.calls == 1
    assert clock.delays == []
    assert producer.sent[0]["headers"][-1] == ("X-Retry-Count", b"0")


async def test_processor_budget_cancels_inflight_attempt():
    """진행 중인 시도도 남은 예산으로 취소된다 → DLQ(0회) → 훅 → FAILED 발행."""
    events: list = []
    service = HangingReportService(events)
    producer = FakeProducer(events)
    processor = report_processor(service, producer, budget_seconds=0.05)

    assert await asyncio.wait_for(processor.process(Record(completed_value())), 5)

    assert service.cancelled == 1
    assert producer.sent[0]["topic"] == "interview.completed.dlq"
    assert producer.sent[0]["headers"][-1] == ("X-Retry-Count", b"0")
    assert service.dead_calls == 1
    assert json.loads(producer.sent[1]["value"])["payload"]["status"] == "FAILED"


async def test_processor_handler_timeout_error_is_retried_not_budget():
    """처리 중 발생한 TimeoutError(예: 발행 대기 초과)는 예산 초과가 아니라 일반 재시도 대상."""
    events: list = []
    sleep = RecordingSleep()
    service = FakeReportService(events, errors=[TimeoutError()])
    processor = report_processor(service, FakeProducer(events), sleep=sleep, budget_seconds=480)

    assert await processor.process(Record(completed_value())) is Disposition.COMMIT
    assert service.calls == 2
    assert sleep.delays == [1.0]


async def test_processor_outer_cancel_propagates_without_dlq():
    """리밸런스·종료로 바깥에서 취소하면 예산 초과로 바꾸지 않고 그대로 취소된다."""
    events: list = []
    service = HangingReportService(events)
    producer = FakeProducer(events)
    processor = report_processor(service, producer, budget_seconds=480)

    task = asyncio.create_task(processor.process(Record(completed_value())))
    await service.entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert service.cancelled == 1
    assert producer.sent == []
    assert service.dead_calls == 0


def test_processor_rejects_non_positive_budget():
    with pytest.raises(ValueError):
        report_processor(FakeReportService([]), FakeProducer([]), budget_seconds=0)


# --- PartitionedConsumerLoop ------------------------------------------------------


async def wait_idle(loop: PartitionedConsumerLoop) -> None:
    for _ in range(200):
        if not loop.inflight_partitions:
            return
        await asyncio.sleep(0)
    raise AssertionError("partition task did not finish")


async def test_loop_pauses_processes_in_order_commits_after_publish_then_resumes():
    events: list = []
    consumer = FakeConsumer(events)
    producer = FakeProducer(events)
    processor = report_processor(FakeReportService(events), producer)
    loop = PartitionedConsumerLoop(consumer, processor, sleep=no_sleep)

    loop.dispatch(
        {TP: [Record(completed_value(), offset=10), Record(completed_value(), offset=11)]}
    )
    assert TP in consumer.paused
    await wait_idle(loop)

    assert events == [
        ("pause", 1),
        ("db_commit", 1),
        ("send", "report.generated"),
        ("commit", 1, 11),
        ("db_commit", 2),
        ("send", "report.generated"),
        ("commit", 1, 12),
        ("resume", 1),
    ]
    assert TP not in consumer.paused


async def test_loop_redelivery_seeks_back_without_commit():
    events: list = []
    consumer = FakeConsumer(events)
    service = FakeReportService(events, errors=[InvalidEventError("x")])
    producer = FakeProducer(events, fail_topics=("interview.completed.dlq",))
    loop = PartitionedConsumerLoop(consumer, report_processor(service, producer), sleep=no_sleep)

    loop.dispatch(
        {TP: [Record(completed_value(), offset=20), Record(completed_value(), offset=21)]}
    )
    await wait_idle(loop)

    assert consumer.commits == []
    assert consumer.seeks == [(TP, 20)]
    assert service.calls == 1  # 뒤 메시지는 처리하지 않는다(순서 유지)
    assert consumer.resumed == [TP]


async def test_loop_revoke_cancels_inflight_and_never_commits():
    events: list = []
    consumer = FakeConsumer(events)
    gate = asyncio.Event()

    class SlowService(FakeReportService):
        async def process(self, event_id, payload):
            await gate.wait()
            return await super().process(event_id, payload)

    service = SlowService(events)
    loop = PartitionedConsumerLoop(
        consumer, report_processor(service, FakeProducer(events)), sleep=no_sleep
    )
    loop.dispatch({TP: [Record(completed_value(), offset=30)]})
    await asyncio.sleep(0)

    await loop.on_partitions_revoked([TP])
    gate.set()
    await asyncio.sleep(0)

    assert loop.inflight_partitions == set()
    assert consumer.commits == []
    assert service.calls == 0
    assert consumer.resumed == []  # 해제된 파티션은 resume하지 않는다


async def test_loop_stops_partition_when_commit_rejected():
    events: list = []
    consumer = FakeConsumer(events)
    consumer.commit_error = CommitFailedError("rebalanced")
    service = FakeReportService(events)
    loop = PartitionedConsumerLoop(
        consumer, report_processor(service, FakeProducer(events)), sleep=no_sleep
    )
    loop.dispatch({TP: [Record(completed_value(), offset=1), Record(completed_value(), offset=2)]})
    await wait_idle(loop)
    assert service.calls == 1


async def test_loop_processes_partitions_concurrently():
    events: list = []
    consumer = FakeConsumer(events)
    started: list[int] = []
    gate = asyncio.Event()

    class BlockingService(FakeReportService):
        async def process(self, event_id, payload):
            started.append(1)
            await gate.wait()
            return await super().process(event_id, payload)

    loop = PartitionedConsumerLoop(
        consumer,
        report_processor(BlockingService(events), FakeProducer(events)),
        sleep=no_sleep,
    )
    tp0, tp2 = TopicPartition(TOPIC, 0), TopicPartition(TOPIC, 2)
    loop.dispatch({tp0: [Record(completed_value(), partition=0)]})
    loop.dispatch({tp2: [Record(completed_value(), partition=2)]})
    for _ in range(10):
        await asyncio.sleep(0)
    assert len(started) == 2
    assert loop.inflight_partitions == {tp0, tp2}
    gate.set()
    await wait_idle(loop)
    assert {next(iter(c)).partition for c in consumer.commits} == {0, 2}


async def test_loop_run_keeps_polling_while_processing():
    """처리가 끝나지 않아도 getmany를 계속 부른다(max.poll.interval 대책)."""
    events: list = []
    gate = asyncio.Event()

    class BlockingService(FakeReportService):
        async def process(self, event_id, payload):
            await gate.wait()
            return await super().process(event_id, payload)

    polls = 0

    class CountingConsumer(FakeConsumer):
        async def getmany(self, *partitions, timeout_ms=0, max_records=None):
            nonlocal polls
            polls += 1
            return await super().getmany(timeout_ms=1)

    consumer = CountingConsumer(events, batches=[{TP: [Record(completed_value())]}])
    loop = PartitionedConsumerLoop(
        consumer,
        report_processor(BlockingService(events), FakeProducer(events)),
        poll_timeout_ms=1,
        sleep=no_sleep,
    )
    runner = asyncio.create_task(loop.run())
    await asyncio.sleep(0.05)
    assert polls > 3
    assert TP in loop.inflight_partitions
    gate.set()
    await asyncio.sleep(0.02)
    runner.cancel()
    with pytest.raises(asyncio.CancelledError):
        await runner
    assert consumer.commits == [{TP: 11}]


async def test_loop_shutdown_cancels_without_commit():
    events: list = []
    consumer = FakeConsumer(events)
    gate = asyncio.Event()

    class SlowService(FakeReportService):
        async def process(self, event_id, payload):
            await gate.wait()

    loop = PartitionedConsumerLoop(
        consumer, report_processor(SlowService(events), FakeProducer(events)), sleep=no_sleep
    )
    loop.dispatch({TP: [Record(completed_value())]})
    await asyncio.sleep(0)
    await loop.shutdown()
    assert consumer.commits == []
    assert loop.inflight_partitions == set()


# --- ConsumerWorker / KafkaRuntime --------------------------------------------------


async def test_worker_reconnects_after_start_failure():
    events: list = []
    consumers: list[FakeConsumer] = []
    sleep = RecordingSleep()

    def factory():
        consumer = FakeConsumer(events)
        if not consumers:
            consumer.start_error = KafkaConnectionError("down")
        consumers.append(consumer)
        return consumer

    worker = ConsumerWorker(
        group_id="ai-report-generator",
        consumer_factory=factory,
        processor=report_processor(FakeReportService(events), FakeProducer(events)),
        poll_timeout_ms=1,
        sleep=sleep,
    )
    task = asyncio.create_task(worker.run())
    await asyncio.wait_for(worker.started.wait(), 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert len(consumers) == 2
    assert consumers[0].stopped
    assert consumers[1].started and consumers[1].stopped
    assert consumers[1].subscribed[0] == [TOPIC]
    assert sleep.delays == [1.0]


async def test_runtime_starts_producer_with_retry_then_consumers_and_stops_in_order():
    events: list = []
    producer = FakeProducer(events)
    producer.start_failures = 2
    created: dict[str, FakeConsumer] = {}
    sleep = RecordingSleep()

    def consumer_factory(group_id: str) -> FakeConsumer:
        created[group_id] = FakeConsumer(events)
        return created[group_id]

    runtime = KafkaRuntime(
        answer_service=FakeAnswerService(),
        report_service=FakeReportService(events),
        request_service=RequestService(FakeRepository([]), FakeLLMAdapter()),
        answer_group="ai-answer-analyzer",
        report_group="ai-report-generator",
        retry_policy=RetryPolicy(),
        producer_factory=lambda: producer,
        consumer_factory=consumer_factory,
        poll_timeout_ms=1,
        sleep=sleep,
    )
    await runtime.start()
    await runtime.wait_until_consuming(2)
    assert sleep.delays == [1.0, 2.0]  # Producer 기동 재시도 백오프
    assert set(created) == {
        "ai-answer-analyzer",
        "ai-report-generator",
        "ai-scoring-worker",
        "ai-report-worker",
    }
    assert created["ai-answer-analyzer"].subscribed[0] == ["answer.submitted"]
    assert created["ai-report-generator"].subscribed[0] == ["interview.completed"]
    assert created["ai-scoring-worker"].subscribed[0] == ["scoring.requested"]
    assert created["ai-report-worker"].subscribed[0] == ["report.requested"]

    await runtime.stop()
    assert all(c.stopped for c in created.values())
    assert producer.stopped


async def test_build_kafka_runtime_reads_message_budget_from_settings():
    events: list = []
    settings = Settings(kafka_message_budget_seconds=123.0)
    runtime = build_kafka_runtime(
        settings,
        pool=object(),  # 서비스는 Consumer가 메시지를 받을 때만 DB를 쓴다
        knowledge=object(),
        llm=object(),
        producer_factory=lambda: FakeProducer(events),
        consumer_factory=lambda group_id: FakeConsumer(events),
        poll_timeout_ms=1,
    )
    await runtime.start()
    try:
        await runtime.wait_until_consuming(2)
        assert [worker._processor.budget_seconds for worker in runtime.workers] == [123.0] * 4
    finally:
        await runtime.stop()

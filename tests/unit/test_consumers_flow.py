"""Consumer 처리 흐름: 핸들러·MessageProcessor·PartitionedConsumerLoop·KafkaRuntime.

aiokafka Consumer·Producer와 LLM은 가짜 객체로 바꾸고, 호출 순서를 `events` 목록에 남겨
"처리 → 결과 발행 → 오프셋 커밋" 순서와 실패 시 커밋하지 않는 것을 확인한다.
"""

import asyncio
import json
import uuid
from dataclasses import dataclass, field

import pytest
from aiokafka import TopicPartition
from aiokafka.errors import CommitFailedError, KafkaConnectionError

from app.consumers.events import (
    EventType,
    InvalidEventError,
    ReportRequestedPayload,
    parse_envelope,
)
from app.consumers.handlers import DeadLetterReason, ReportRequestedHandler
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
from tests.fakes import FakeRepository

TOPIC = "report.requested"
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


class FakeReportHandler(ReportRequestedHandler):
    """결과 레코드는 실제 핸들러가 만든다. 시도·훅 호출을 기록하고 정해 둔 예외를 던진다."""

    def __init__(self, events: list, *, errors=(), hook_errors=()) -> None:
        super().__init__(RequestService(FakeRepository([]), FakeLLMAdapter()))
        self.events = events
        self.errors = list(errors)
        self.hook_errors = list(hook_errors)
        self.calls = 0
        self.dead_calls = 0
        self.trace_ids: list[str | None] = []

    async def handle(self, envelope):
        self.calls += 1
        self.trace_ids.append(get_trace_id())
        if self.errors:
            self.events.append(("handle_failed", self.calls))
            raise self.errors.pop(0)
        self.events.append(("handled", self.calls))
        return await super().handle(envelope)

    async def on_dead_letter(self, envelope, reason):
        self.dead_calls += 1
        self.events.append(("dead_hook", envelope.payload.session_id))
        if self.hook_errors:
            raise self.hook_errors.pop(0)
        return await super().on_dead_letter(envelope, reason)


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


def report_value(event_id: uuid.UUID | None = None, trace_id: str = "trace-body") -> bytes:
    return json.dumps(
        {
            "eventId": str(event_id or uuid.uuid4()),
            "traceId": trace_id,
            "eventType": "REPORT_REQUESTED",
            "occurredAt": "2026-12-03T11:40:08.123+09:00",
            "payload": {
                "sessionId": 1024,
                "occupation": "ICT",
                "experience": "NEW",
                "items": [
                    {
                        "step": 1,
                        "questionType": "MAIN",
                        "questionText": "q",
                        "answerText": "a",
                        "score": 80,
                        "feedback": "f",
                    }
                ],
                "intentCounts": {},
                "emotionCounts": {},
            },
        }
    ).encode()


def report_processor(handler, producer, sleep=no_sleep, policy=None, **kwargs) -> MessageProcessor:
    publisher = EventPublisher(producer, send_timeout_seconds=1)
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


class SlowFailingHandler(FakeReportHandler):
    """시도마다 시계를 attempt_seconds만큼 돌리고 실패한다."""

    def __init__(self, events: list, clock: FakeClock, attempt_seconds: float) -> None:
        super().__init__(events)
        self.clock = clock
        self.attempt_seconds = attempt_seconds

    async def handle(self, envelope):
        self.calls += 1
        self.clock.now += self.attempt_seconds
        self.events.append(("handle_failed", self.calls))
        raise LLMTimeoutError("slow")


class HangingHandler(FakeReportHandler):
    """취소될 때까지 기다린다. 취소되면 기록을 남긴다."""

    def __init__(self, events: list) -> None:
        super().__init__(events)
        self.cancelled = 0
        self.entered = asyncio.Event()

    async def handle(self, envelope):
        self.calls += 1
        self.entered.set()
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            self.cancelled += 1
            raise


# --- 핸들러 --------------------------------------------------------------------


async def test_handler_returns_result_without_publishing():
    events: list = []
    handler = FakeReportHandler(events)
    event_id = uuid.uuid4()

    result = await handler.handle(handler.parse(report_value(event_id)))

    assert events == [("handled", 1)]  # 발행은 MessageProcessor가 한다
    assert result.topic == "report.finished"
    assert result.key == b"1024"
    body = json.loads(result.value)
    assert dict(result.headers) == {
        "X-Trace-Id": b"trace-body",
        "X-Event-Id": body["eventId"].encode(),
        "X-Retry-Count": b"0",
    }
    assert body["payload"]["requestId"] == str(event_id)
    assert body["payload"]["status"] == "COMPLETED"


@pytest.mark.parametrize(
    "reason", [DeadLetterReason.RETRIES_EXHAUSTED, DeadLetterReason.BUDGET_EXCEEDED]
)
async def test_handler_dead_letter_returns_failed_result(reason):
    handler = FakeReportHandler([])
    result = await handler.on_dead_letter(handler.parse(report_value()), reason)
    payload = json.loads(result.value)["payload"]
    assert payload.pop("requestId")
    assert payload == {
        "sessionId": 1024,
        "status": "FAILED",
        "categoryScores": None,
        "overallFeedback": None,
        "strengths": None,
        "weaknesses": None,
    }


async def test_handler_dead_letter_has_no_result_for_invalid_event():
    handler = FakeReportHandler([])
    envelope = handler.parse(report_value())
    assert await handler.on_dead_letter(envelope, DeadLetterReason.INVALID_EVENT) is None


# --- MessageProcessor -------------------------------------------------------------


async def test_processor_success_binds_header_trace_id_and_restores():
    events: list = []
    handler = FakeReportHandler(events)
    processor = report_processor(handler, FakeProducer(events))
    before = get_trace_id()

    assert await processor.process(Record(report_value())) is Disposition.COMMIT

    assert handler.trace_ids == ["trace-h"]
    assert get_trace_id() == before


async def test_processor_uses_body_trace_id_without_header():
    events: list = []
    handler = FakeReportHandler(events)
    processor = report_processor(handler, FakeProducer(events))
    await processor.process(Record(report_value(trace_id="body-trace"), headers=[]))
    assert handler.trace_ids == ["body-trace"]


@pytest.mark.parametrize("header", [b"trace.h", b"a" * 65, b"  "], ids=["점", "65자", "공백"])
async def test_processor_uses_body_trace_id_when_header_trace_id_invalid(header):
    events: list = []
    handler = FakeReportHandler(events)
    processor = report_processor(handler, FakeProducer(events))
    record = Record(report_value(trace_id="body-trace"), headers=[("X-Trace-Id", header)])
    await processor.process(record)
    assert handler.trace_ids == ["body-trace"]


async def test_processor_retries_with_backoff_then_succeeds():
    events: list = []
    sleep = RecordingSleep()
    handler = FakeReportHandler(events, errors=[LLMTimeoutError("t"), RuntimeError("db")])
    producer = FakeProducer(events)
    processor = report_processor(handler, producer, sleep=sleep)

    assert await processor.process(Record(report_value())) is Disposition.COMMIT

    assert sleep.delays == [1.0, 2.0]
    assert handler.calls == 3
    assert [e for e in events if e[0] == "send"] == [("send", "report.finished")]


async def test_processor_retries_exhausted_sends_dlq_same_partition_then_hook():
    events: list = []
    sleep = RecordingSleep()
    handler = FakeReportHandler(events, errors=[LLMTimeoutError("t")] * 4)
    producer = FakeProducer(events)
    processor = report_processor(handler, producer, sleep=sleep)
    record = Record(report_value(), offset=41)

    assert await processor.process(record) is Disposition.COMMIT

    assert handler.calls == 4  # 첫 시도 + 재시도 3회
    assert sleep.delays == [1.0, 2.0, 4.0]
    dlq = producer.sent[0]
    assert dlq["topic"] == "report.requested.dlq"
    assert dlq["partition"] == 1
    assert dlq["key"] == b"1024"
    assert dlq["value"] == record.value
    assert dlq["headers"] == [("X-Trace-Id", b"trace-h"), ("X-Retry-Count", b"3")]
    # DLQ 적재 → 훅 → FAILED 결과 발행 순서
    assert events[-3:] == [
        ("send", "report.requested.dlq"),
        ("dead_hook", 1024),
        ("send", "report.finished"),
    ]
    failed = json.loads(producer.sent[1]["value"])
    assert failed["payload"]["status"] == "FAILED"


async def test_processor_invalid_json_goes_to_dlq_without_retry(caplog):
    events: list = []
    sleep = RecordingSleep()
    handler = FakeReportHandler(events)
    producer = FakeProducer(events)
    processor = report_processor(handler, producer, sleep=sleep)

    with caplog.at_level("ERROR", logger="app.consumers.processor"):
        assert await processor.process(Record(b"{not json")) is Disposition.COMMIT

    assert handler.calls == 0
    assert handler.dead_calls == 0  # 파싱 불가 → 훅 없음
    assert sleep.delays == []
    assert producer.sent[0]["headers"][-1] == ("X-Retry-Count", b"0")
    assert producer.sent[0]["value"] == b"{not json"
    dlq_logs = [r for r in caplog.records if getattr(r, "dlqTopic", None)]
    assert len(dlq_logs) == 1
    assert dlq_logs[0].dlqTopic == "report.requested.dlq"
    assert dlq_logs[0].errorType == "InvalidEventError"
    assert dlq_logs[0].levelname == "ERROR"


@pytest.mark.parametrize(
    "trace_id", ["a" * 65, "trace.id", "trace_id", ""], ids=["65자", "점", "밑줄", "빈값"]
)
async def test_processor_invalid_body_trace_id_goes_to_dlq_without_retry(trace_id):
    """본문 traceId가 `^[A-Za-z0-9-]{1,64}$`를 어기면 계약 위반 → 재시도 없이 DLQ (4-2 1-1)."""
    events: list = []
    sleep = RecordingSleep()
    handler = FakeReportHandler(events)
    producer = FakeProducer(events)
    processor = report_processor(handler, producer, sleep=sleep)
    value = json.loads(report_value())
    value["traceId"] = trace_id
    raw = json.dumps(value).encode()

    assert await processor.process(Record(raw)) is Disposition.COMMIT

    assert handler.calls == 0
    assert sleep.delays == []
    assert producer.sent[0]["topic"] == "report.requested.dlq"
    assert producer.sent[0]["headers"][-1] == ("X-Retry-Count", b"0")


def test_body_trace_id_accepts_64_chars():
    value = json.loads(report_value())
    value["traceId"] = "A-9" + "a" * 61
    envelope = parse_envelope(json.dumps(value), ReportRequestedPayload, EventType.REPORT_REQUESTED)
    assert envelope.trace_id == value["traceId"]


async def test_processor_contract_violation_from_handler_skips_retry():
    events: list = []
    sleep = RecordingSleep()
    handler = FakeReportHandler(events, errors=[InvalidEventError("x")])
    producer = FakeProducer(events)
    processor = report_processor(handler, producer, sleep=sleep)

    assert await processor.process(Record(report_value())) is Disposition.COMMIT

    assert handler.calls == 1
    assert sleep.delays == []
    assert producer.sent[0]["headers"][-1] == ("X-Retry-Count", b"0")
    assert handler.dead_calls == 1


async def test_processor_publish_failure_retries_publish_only():
    """발행 실패 → 결과를 들고 발행만 재시도한다. 핸들러를 다시 부르지 않는다."""
    events: list = []
    handler = FakeReportHandler(events)
    producer = FakeProducer(events, fail_times=1)
    processor = report_processor(handler, producer)

    assert await processor.process(Record(report_value())) is Disposition.COMMIT
    assert events == [
        ("handled", 1),
        ("send_failed", "report.finished"),
        ("send", "report.finished"),
    ]


async def test_processor_dlq_publish_failure_requests_redelivery(caplog):
    events: list = []
    handler = FakeReportHandler(events, errors=[InvalidEventError("x")])
    producer = FakeProducer(events, fail_topics=("report.requested.dlq",))
    processor = report_processor(handler, producer)

    with caplog.at_level("ERROR", logger="app.consumers.processor"):
        assert await processor.process(Record(report_value())) is Disposition.REDELIVER

    assert handler.dead_calls == 0  # 적재 실패면 훅도 부르지 않는다
    assert not [r for r in caplog.records if getattr(r, "dlqTopic", None)]


async def test_processor_dead_letter_hook_is_retried_then_given_up():
    events: list = []
    sleep = RecordingSleep()
    handler = FakeReportHandler(
        events, errors=[InvalidEventError("x")], hook_errors=[RuntimeError("x")] * 4
    )
    producer = FakeProducer(events)
    processor = report_processor(handler, producer, sleep=sleep)

    assert await processor.process(Record(report_value())) is Disposition.COMMIT
    assert handler.dead_calls == 4
    assert sleep.delays == [1.0, 2.0, 4.0]
    assert [sent["topic"] for sent in producer.sent] == ["report.requested.dlq"]


async def test_processor_logs_do_not_contain_answer_text(caplog):
    events: list = []
    handler = FakeReportHandler(events, errors=[RuntimeError("secret answer text")] * 4)
    processor = report_processor(handler, FakeProducer(events))
    with caplog.at_level("DEBUG"):
        await processor.process(Record(report_value()))
    assert "secret answer text" not in caplog.text


async def test_processor_budget_stops_retries_and_sends_actual_retry_count(caplog):
    """시도마다 200초 → 0s 시작, 200s 실패(재시도 1), 401s 실패(재시도 2), 603s 실패 →
    예산 480초를 넘었으므로 세 번째 재시도 없이 DLQ, X-Retry-Count는 실제 재시도 횟수 2."""
    events: list = []
    clock = FakeClock()
    handler = SlowFailingHandler(events, clock, attempt_seconds=200)
    producer = FakeProducer(events)
    processor = report_processor(
        handler, producer, sleep=clock.sleep, budget_seconds=480, clock=clock
    )

    with caplog.at_level("WARNING", logger="app.consumers.processor"):
        assert await processor.process(Record(report_value())) is Disposition.COMMIT

    assert handler.calls == 3
    assert clock.delays == [1.0, 2.0]
    dlq = producer.sent[0]
    assert dlq["topic"] == "report.requested.dlq"
    assert dlq["headers"][-1] == ("X-Retry-Count", b"2")
    assert handler.dead_calls == 1  # 예산 초과도 DLQ 훅(FAILED 결과)을 부른다
    [dlq_log] = [r for r in caplog.records if getattr(r, "dlqTopic", None)]
    assert dlq_log.reason == "BUDGET_EXCEEDED"
    assert dlq_log.retryCount == 2


async def test_processor_budget_skips_retry_when_backoff_would_exceed_budget():
    """첫 시도가 9.5초 걸렸고 예산 10초 → 1초 대기 뒤엔 예산이 없다 → 기다리지 않고 DLQ(0회)."""
    events: list = []
    clock = FakeClock()
    handler = SlowFailingHandler(events, clock, attempt_seconds=9.5)
    producer = FakeProducer(events)
    processor = report_processor(
        handler, producer, sleep=clock.sleep, budget_seconds=10, clock=clock
    )

    assert await processor.process(Record(report_value())) is Disposition.COMMIT

    assert handler.calls == 1
    assert clock.delays == []
    assert producer.sent[0]["headers"][-1] == ("X-Retry-Count", b"0")


async def test_processor_budget_cancels_inflight_attempt():
    """진행 중인 시도도 남은 예산으로 취소된다 → DLQ(0회) → 훅 → FAILED 발행."""
    events: list = []
    handler = HangingHandler(events)
    producer = FakeProducer(events)
    processor = report_processor(handler, producer, budget_seconds=0.05)

    assert await asyncio.wait_for(processor.process(Record(report_value())), 5)

    assert handler.cancelled == 1
    assert producer.sent[0]["topic"] == "report.requested.dlq"
    assert producer.sent[0]["headers"][-1] == ("X-Retry-Count", b"0")
    assert handler.dead_calls == 1
    assert json.loads(producer.sent[1]["value"])["payload"]["status"] == "FAILED"


async def test_processor_handler_timeout_error_is_retried_not_budget():
    """처리 중 발생한 TimeoutError는 예산 초과가 아니라 일반 재시도 대상."""
    events: list = []
    sleep = RecordingSleep()
    handler = FakeReportHandler(events, errors=[TimeoutError()])
    processor = report_processor(handler, FakeProducer(events), sleep=sleep, budget_seconds=480)

    assert await processor.process(Record(report_value())) is Disposition.COMMIT
    assert handler.calls == 2
    assert sleep.delays == [1.0]


async def test_processor_outer_cancel_propagates_without_dlq():
    """리밸런스·종료로 바깥에서 취소하면 예산 초과로 바꾸지 않고 그대로 취소된다."""
    events: list = []
    handler = HangingHandler(events)
    producer = FakeProducer(events)
    processor = report_processor(handler, producer, budget_seconds=480)

    task = asyncio.create_task(processor.process(Record(report_value())))
    await handler.entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert handler.cancelled == 1
    assert producer.sent == []
    assert handler.dead_calls == 0


def test_processor_rejects_non_positive_budget():
    with pytest.raises(ValueError):
        report_processor(FakeReportHandler([]), FakeProducer([]), budget_seconds=0)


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
    processor = report_processor(FakeReportHandler(events), producer)
    loop = PartitionedConsumerLoop(consumer, processor, sleep=no_sleep)

    loop.dispatch({TP: [Record(report_value(), offset=10), Record(report_value(), offset=11)]})
    assert TP in consumer.paused
    await wait_idle(loop)

    assert events == [
        ("pause", 1),
        ("handled", 1),
        ("send", "report.finished"),
        ("commit", 1, 11),
        ("handled", 2),
        ("send", "report.finished"),
        ("commit", 1, 12),
        ("resume", 1),
    ]
    assert TP not in consumer.paused


async def test_loop_redelivery_seeks_back_without_commit():
    events: list = []
    consumer = FakeConsumer(events)
    handler = FakeReportHandler(events, errors=[InvalidEventError("x")])
    producer = FakeProducer(events, fail_topics=("report.requested.dlq",))
    loop = PartitionedConsumerLoop(consumer, report_processor(handler, producer), sleep=no_sleep)

    loop.dispatch({TP: [Record(report_value(), offset=20), Record(report_value(), offset=21)]})
    await wait_idle(loop)

    assert consumer.commits == []
    assert consumer.seeks == [(TP, 20)]
    assert handler.calls == 1  # 뒤 메시지는 처리하지 않는다(순서 유지)
    assert consumer.resumed == [TP]


async def test_loop_revoke_cancels_inflight_and_never_commits():
    events: list = []
    consumer = FakeConsumer(events)
    gate = asyncio.Event()

    class SlowHandler(FakeReportHandler):
        async def handle(self, envelope):
            await gate.wait()
            return await super().handle(envelope)

    handler = SlowHandler(events)
    loop = PartitionedConsumerLoop(
        consumer, report_processor(handler, FakeProducer(events)), sleep=no_sleep
    )
    loop.dispatch({TP: [Record(report_value(), offset=30)]})
    await asyncio.sleep(0)

    await loop.on_partitions_revoked([TP])
    gate.set()
    await asyncio.sleep(0)

    assert loop.inflight_partitions == set()
    assert consumer.commits == []
    assert handler.calls == 0
    assert consumer.resumed == []  # 해제된 파티션은 resume하지 않는다


async def test_loop_stops_partition_when_commit_rejected():
    events: list = []
    consumer = FakeConsumer(events)
    consumer.commit_error = CommitFailedError("rebalanced")
    handler = FakeReportHandler(events)
    loop = PartitionedConsumerLoop(
        consumer, report_processor(handler, FakeProducer(events)), sleep=no_sleep
    )
    loop.dispatch({TP: [Record(report_value(), offset=1), Record(report_value(), offset=2)]})
    await wait_idle(loop)
    assert handler.calls == 1


async def test_loop_processes_partitions_concurrently():
    events: list = []
    consumer = FakeConsumer(events)
    started: list[int] = []
    gate = asyncio.Event()

    class BlockingHandler(FakeReportHandler):
        async def handle(self, envelope):
            started.append(1)
            await gate.wait()
            return await super().handle(envelope)

    loop = PartitionedConsumerLoop(
        consumer,
        report_processor(BlockingHandler(events), FakeProducer(events)),
        sleep=no_sleep,
    )
    tp0, tp2 = TopicPartition(TOPIC, 0), TopicPartition(TOPIC, 2)
    loop.dispatch({tp0: [Record(report_value(), partition=0)]})
    loop.dispatch({tp2: [Record(report_value(), partition=2)]})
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

    class BlockingHandler(FakeReportHandler):
        async def handle(self, envelope):
            await gate.wait()
            return await super().handle(envelope)

    polls = 0

    class CountingConsumer(FakeConsumer):
        async def getmany(self, *partitions, timeout_ms=0, max_records=None):
            nonlocal polls
            polls += 1
            return await super().getmany(timeout_ms=1)

    consumer = CountingConsumer(events, batches=[{TP: [Record(report_value())]}])
    loop = PartitionedConsumerLoop(
        consumer,
        report_processor(BlockingHandler(events), FakeProducer(events)),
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

    class SlowHandler(FakeReportHandler):
        async def handle(self, envelope):
            await gate.wait()

    loop = PartitionedConsumerLoop(
        consumer, report_processor(SlowHandler(events), FakeProducer(events)), sleep=no_sleep
    )
    loop.dispatch({TP: [Record(report_value())]})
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
        group_id="ai-report-worker",
        consumer_factory=factory,
        processor=report_processor(FakeReportHandler(events), FakeProducer(events)),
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
        request_service=RequestService(FakeRepository([]), FakeLLMAdapter()),
        retry_policy=RetryPolicy(),
        producer_factory=lambda: producer,
        consumer_factory=consumer_factory,
        poll_timeout_ms=1,
        sleep=sleep,
    )
    await runtime.start()
    await runtime.wait_until_consuming(2)
    assert sleep.delays == [1.0, 2.0]  # Producer 기동 재시도 백오프
    assert set(created) == {"ai-scoring-worker", "ai-report-worker"}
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
        knowledge=object(),
        llm=object(),
        producer_factory=lambda: FakeProducer(events),
        consumer_factory=lambda group_id: FakeConsumer(events),
        poll_timeout_ms=1,
    )
    await runtime.start()
    try:
        await runtime.wait_until_consuming(2)
        assert [worker._processor.budget_seconds for worker in runtime.workers] == [123.0] * 2
    finally:
        await runtime.stop()

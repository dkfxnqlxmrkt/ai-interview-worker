"""scoring.requested·report.requested 처리: 결과 발행 재시도, 실패 처리, 선점.

실제 Kafka·Worker DB로 하는 확인은 `tests/integration/test_request_flow_kafka.py`에 있다.
"""

import asyncio
import json
import uuid
from functools import partial

import pytest
from aiokafka.errors import KafkaConnectionError
from psycopg import OperationalError

from app.consumers.events import InvalidEventError
from app.consumers.handlers import ReportRequestedHandler, ScoringRequestedHandler
from app.consumers.processor import Disposition, MessageProcessor
from app.consumers.producer import EventPublisher
from app.consumers.retry import RetryPolicy
from app.llm.base import LLMTimeoutError
from app.llm.fake import FakeLLMAdapter
from app.llm.priority import PriorityLLMAdapter
from app.scoring.request_service import RequestService
from tests.contracts import assert_contract, example
from tests.fakes import FakeRepository, make_item
from tests.unit.test_consumers_flow import FakeProducer, Record, RecordingSleep
from tests.unit.test_llm_priority import FOLLOW_UP

SCORING_FINISHED = "events/scoring.finished.schema.json"
REPORT_FINISHED = "events/report.finished.schema.json"


def record(topic: str, body: dict | None = None) -> Record:
    body = example("events", topic) if body is None else body
    return Record(json.dumps(body).encode(), topic=topic)


def make(topic, producer, *, llm=None, knowledge=None, sleep=None, **kwargs):
    handler_type = {
        "scoring.requested": ScoringRequestedHandler,
        "report.requested": ReportRequestedHandler,
    }[topic]
    service = RequestService(knowledge or FakeRepository([make_item(381)]), llm or FakeLLMAdapter())
    return MessageProcessor(
        handler_type(service),
        EventPublisher(producer),
        RetryPolicy(),
        sleep=sleep or RecordingSleep(),
        **kwargs,
    )


TOPICS = pytest.mark.parametrize(
    ("topic", "finished", "schema"),
    [
        ("scoring.requested", "scoring.finished", SCORING_FINISHED),
        ("report.requested", "report.finished", REPORT_FINISHED),
    ],
    ids=["scoring", "report"],
)


@TOPICS
async def test_publish_failure_retries_publish_only(topic, finished, schema):
    """발행이 6번 실패해도 LLM은 한 번만 부르고, 처리 예산과 재시도 횟수를 쓰지 않는다."""
    events: list = []
    producer = FakeProducer(events, fail_times=6)
    llm = FakeLLMAdapter()
    sleep = RecordingSleep()
    disposition = await make(topic, producer, llm=llm, sleep=sleep, budget_seconds=5).process(
        record(topic)
    )
    assert disposition is Disposition.COMMIT
    assert len(llm.evaluation_requests) + len(llm.report_requests) == 1
    assert sleep.delays == [1, 2, 4, 8, 16, 30]
    [sent] = producer.sent
    assert sent["topic"] == finished
    body = json.loads(sent["value"])
    assert_contract(schema, body)
    assert body["payload"]["status"] == "COMPLETED"


@TOPICS
async def test_slow_publish_is_not_cut_by_budget_or_send_timeout(topic, finished, schema):
    """발행을 기다리는 동안 처리 예산과 발행 상한이 지나도 끊지 않는다(다시 보내지도 않는다)."""
    events: list = []
    release = asyncio.Event()

    class SlowProducer(FakeProducer):
        calls = 0

        async def send_and_wait(self, *args, **kwargs):
            self.calls += 1
            await release.wait()
            await super().send_and_wait(*args, **kwargs)

    producer = SlowProducer(events)
    processor = make(topic, producer, budget_seconds=0.05)
    processor._publisher = EventPublisher(producer, send_timeout_seconds=0.05)
    task = asyncio.create_task(processor.process(record(topic)))
    await asyncio.sleep(0.2)
    assert not task.done()
    release.set()
    assert await task is Disposition.COMMIT
    assert producer.calls == 1
    assert [sent["topic"] for sent in producer.sent] == [finished]


@TOPICS
async def test_failed_result_waits_for_publish_after_dlq(topic, finished, schema):
    """재시도 소진 → DLQ → FAILED 결과. FAILED 발행도 확인될 때까지 재시도한다."""
    llm = FakeLLMAdapter()
    llm.fail_next(*[LLMTimeoutError("x")] * 4)
    sleep = RecordingSleep()

    class ResultFailsFirst(FakeProducer):
        failures = 5

        async def send_and_wait(self, topic, **kwargs):
            if topic == finished and self.failures:
                self.failures -= 1
                raise KafkaConnectionError("down")
            await super().send_and_wait(topic, **kwargs)

    producer = ResultFailsFirst([])
    disposition = await make(topic, producer, llm=llm, sleep=sleep).process(record(topic))
    assert disposition is Disposition.COMMIT
    assert sleep.delays == [1, 2, 4, 1, 2, 4, 8, 16]  # 처리 3번 + 발행 5번
    assert [sent["topic"] for sent in producer.sent] == [f"{topic}.dlq", finished]
    assert dict(producer.sent[0]["headers"])["X-Retry-Count"] == b"3"
    body = json.loads(producer.sent[1]["value"])
    assert_contract(schema, body)
    assert body["payload"]["status"] == "FAILED"
    assert body["payload"]["requestId"] == example("events", topic)["eventId"]


@TOPICS
async def test_budget_exceeded_sends_failed_result(topic, finished, schema):
    class HangingLLM(FakeLLMAdapter):
        async def evaluate_answer(self, request):
            await asyncio.Event().wait()

        async def generate_report(self, request):
            await asyncio.Event().wait()

    producer = FakeProducer([])
    disposition = await make(topic, producer, llm=HangingLLM(), budget_seconds=0.05).process(
        record(topic)
    )
    assert disposition is Disposition.COMMIT
    assert [sent["topic"] for sent in producer.sent] == [f"{topic}.dlq", finished]
    assert json.loads(producer.sent[1]["value"])["payload"]["status"] == "FAILED"


@TOPICS
async def test_invalid_request_goes_to_dlq_without_result(topic, finished, schema):
    body = example("events", topic)
    del body["payload"]["sessionId"]
    producer = FakeProducer([])
    assert await make(topic, producer).process(record(topic, body)) is Disposition.COMMIT
    assert [sent["topic"] for sent in producer.sent] == [f"{topic}.dlq"]
    assert dict(producer.sent[0]["headers"])["X-Retry-Count"] == b"0"


@TOPICS
async def test_contract_violation_during_processing_has_no_result(topic, finished, schema):
    class RejectingLLM(FakeLLMAdapter):
        async def evaluate_answer(self, request):
            raise InvalidEventError("x")

        async def generate_report(self, request):
            raise InvalidEventError("x")

    producer = FakeProducer([])
    await make(topic, producer, llm=RejectingLLM()).process(record(topic))
    assert [sent["topic"] for sent in producer.sent] == [f"{topic}.dlq"]


@TOPICS
async def test_cancel_while_waiting_for_publish_ends_without_commit(topic, finished, schema):
    producer = FakeProducer([], fail_topics=(finished,))
    processor = make(topic, producer, sleep=asyncio.sleep)
    task = asyncio.create_task(processor.process(record(topic)))
    await asyncio.sleep(0.05)
    assert not task.done()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 0.5)


async def test_same_request_gives_same_event_id():
    producer = FakeProducer([])
    processor = make("scoring.requested", producer)
    for _ in range(2):
        await processor.process(record("scoring.requested"))
    first, second = (json.loads(sent["value"]) for sent in producer.sent)
    assert first["eventId"] == second["eventId"] != first["payload"]["requestId"]


async def test_knowledge_db_failure_is_retried_not_scored_without_ideal_answer():
    class DownOnce(FakeRepository):
        async def find_by_idx(self, idx):
            if not self.idx_calls:
                self.idx_calls.append(idx)
                raise OperationalError("down")
            return await super().find_by_idx(idx)

    llm = FakeLLMAdapter()
    sleep = RecordingSleep()
    producer = FakeProducer([])
    processor = make(
        "scoring.requested", producer, llm=llm, knowledge=DownOnce([make_item(381)]), sleep=sleep
    )
    await processor.process(record("scoring.requested"))
    assert sleep.delays == [1]
    assert [r.ideal_answer for r in llm.evaluation_requests] == ["모범 답안 381"]


@pytest.mark.parametrize("knowledge_id", [None, 999], ids=["null", "missing-row"])
async def test_scores_without_ideal_answer(knowledge_id):
    body = example("events", "scoring.requested")
    body["payload"]["knowledgeId"] = knowledge_id
    llm = FakeLLMAdapter()
    producer = FakeProducer([])
    await make("scoring.requested", producer, llm=llm).process(record("scoring.requested", body))
    assert [r.ideal_answer for r in llm.evaluation_requests] == [None]
    assert json.loads(producer.sent[0]["value"])["payload"]["status"] == "COMPLETED"


async def test_scoring_uses_gate_without_delay():
    """우선순위 게이트는 거치되 리포트용 고정 delay는 쓰지 않는다."""
    gate = PriorityLLMAdapter(
        FakeLLMAdapter(),
        background_concurrency=1,
        background_delay_seconds=60,
        background_quiet_seconds=0,
    )
    handler = ScoringRequestedHandler(RequestService(FakeRepository([]), gate))
    async with asyncio.timeout(1):
        await handler.handle(handler.parse(record("scoring.requested").value))


@pytest.mark.parametrize("topic", ["scoring.requested", "report.requested"])
async def test_preempted_call_completes_without_retry(topic):
    """꼬리질문에 선점된 채점·리포트는 재시도·DLQ 없이 다시 실행돼 결과를 한 번 보낸다."""
    running = asyncio.Event()

    class SlowFirstCall(FakeLLMAdapter):
        calls = 0

        async def _slow(self, call):
            self.calls += 1
            if self.calls == 1:
                running.set()
                await asyncio.Event().wait()
            return await call()

        async def evaluate_answer(self, request):
            return await self._slow(partial(super().evaluate_answer, request))

        async def generate_report(self, request):
            return await self._slow(partial(super().generate_report, request))

    llm = SlowFirstCall()
    gate = PriorityLLMAdapter(
        llm, background_concurrency=1, background_delay_seconds=0, background_quiet_seconds=0
    )
    sleep = RecordingSleep()
    producer = FakeProducer([])
    processor = make(topic, producer, llm=gate, sleep=sleep, budget_seconds=480)
    task = asyncio.create_task(processor.process(record(topic)))
    await running.wait()
    await gate.generate_follow_up(FOLLOW_UP)
    async with asyncio.timeout(1):
        assert await task is Disposition.COMMIT
    assert llm.calls == 2
    assert sleep.delays == []
    [sent] = producer.sent
    assert json.loads(sent["value"])["payload"]["status"] == "COMPLETED"


@TOPICS
async def test_logs_do_not_contain_request_or_result_text(topic, finished, schema, capsys, caplog):
    secret = f"비밀-{uuid.uuid4()}"
    body = example("events", topic)
    target = body["payload"] if topic == "scoring.requested" else body["payload"]["items"][0]
    target["answerText"] = target["questionText"] = secret
    target["feedback"] = secret
    llm = FakeLLMAdapter()
    llm.fail_next(LLMTimeoutError(secret))
    producer = FakeProducer([], fail_times=1)
    with caplog.at_level("DEBUG", logger="app"):
        await make(topic, producer, llm=llm).process(record(topic, body))
    logged = "".join(str(vars(entry)) for entry in caplog.records) + capsys.readouterr().out
    assert "result published" in logged
    assert secret not in logged

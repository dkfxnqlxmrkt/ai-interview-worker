"""scoring.requested·report.requested 통합 테스트 (AIS-106): 실제 Kafka + Worker DB.

- 면접 DB는 접속할 수 없는 주소다(`dead_pool`). 새 처리가 면접 DB를 건드리면 여기서 모두 실패한다.
- LLM은 가짜지만 lifespan과 같은 우선순위 게이트(Worker DB로 조율)로 감싼다.
- 공용 브로커를 쓰는 테스트와, 토픽이 없는 상태·재기동을 보려고 브로커를 따로 띄우는 테스트가 있다.
"""

import asyncio
import contextlib
import json
import time
import uuid
from collections.abc import AsyncIterator, Callable
from dataclasses import replace

import pytest
import pytest_asyncio
from aiokafka import AIOKafkaProducer
from psycopg_pool import PoolTimeout

from app.consumers.runtime import KafkaRuntime, build_kafka_runtime
from app.core.enums import Experience, Occupation
from app.db.pool import create_pool
from app.llm.base import (
    AnswerEvaluation,
    CategoryScores,
    EmotionTag,
    IntentTag,
    LLMUnavailableError,
    ReportResult,
)
from app.llm.factory import wrap_with_priority
from tests.contracts import assert_contract
from tests.integration.conftest import SeedRow, insert_knowledge, unit_vector
from tests.integration.kafka_support import (
    OLD_TOPICS,
    TOPICS,
    WAIT_SECONDS,
    collect,
    committed_offsets,
    create_topics,
    envelope,
    input_headers,
    kafka_container,
    other_partition,
)

pytestmark = pytest.mark.integration

SCORING_GROUP = "ai-scoring-worker"
REPORT_GROUP = "ai-report-worker"
FAIL_MARKER = "[FAIL]"


class ScriptedLLM:
    """질문에 FAIL_MARKER가 있으면 항상 실패한다. `hold`를 주면 풀릴 때까지 채점이 끝나지 않는다."""

    def __init__(self, hold: asyncio.Event | None = None) -> None:
        self.hold = hold
        self.evaluations: list = []
        self.reports: list = []

    async def generate_follow_up(self, request):  # pragma: no cover - 이 테스트에서 안 씀
        raise NotImplementedError

    async def evaluate_answer(self, request) -> AnswerEvaluation:
        self.evaluations.append(request)
        if self.hold is not None:
            await self.hold.wait()
        if FAIL_MARKER in request.question_text:
            raise LLMUnavailableError("scripted failure")
        return AnswerEvaluation(
            score=82.455,
            feedback="피드백",
            summary="요약",
            intents=[
                IntentTag(sentence=2, category="technology"),
                IntentTag(sentence=9, category="etc"),
            ],
            emotions=[EmotionTag(sentence=1, category="neutral")],
        )

    async def generate_report(self, request) -> ReportResult:
        self.reports.append(request)
        if FAIL_MARKER in request.items[0].question_text:
            raise LLMUnavailableError("scripted failure")
        return ReportResult(
            category_scores=CategoryScores(expertise=80, logic=75, communication=90, attitude=85),
            overall_feedback="총평",
            strengths=["강점"],
            weaknesses=["약점"],
        )

    async def aclose(self) -> None:
        return None

    def calls_for(self, question: str) -> int:
        requests = self.evaluations + [report.items[0] for report in self.reports]
        return sum(request.question_text == question for request in requests)


# --- 런타임 -----------------------------------------------------------------------


@contextlib.asynccontextmanager
async def running(
    bootstrap: str, postgres, worker_db, knowledge_repo, llm
) -> AsyncIterator[KafkaRuntime]:
    """면접 DB가 없는 상태로 띄운 런타임. 발행 실패를 빨리 보려고 요청 시간 제한만 1초로 둔다."""
    dead_db = replace(postgres, host="127.0.0.1", port=1)
    settings = dead_db.settings(
        **worker_db.as_worker_db(),
        kafka_bootstrap_servers=bootstrap,
        kafka_retry_initial_seconds=0.05,
        llm_background_delay_seconds=0,
        db_pool_timeout_seconds=0.5,
    )
    dead_pool = create_pool(settings)
    await dead_pool.open(wait=False)
    with pytest.raises(PoolTimeout):  # 정말 접속할 수 없는지 확인
        await dead_pool.getconn(timeout=0.2)
    gate = wrap_with_priority(llm, settings, dead_pool)
    await gate.start()
    runtime = build_kafka_runtime(
        settings,
        dead_pool,
        knowledge_repo,
        gate,
        session_gate=gate,
        poll_timeout_ms=200,
        producer_factory=lambda: AIOKafkaProducer(
            bootstrap_servers=bootstrap,
            acks="all",
            enable_idempotence=True,
            request_timeout_ms=1000,
        ),
    )
    await runtime.start()
    try:
        yield runtime
    finally:
        await runtime.stop()
        await gate.aclose()
        await dead_pool.close()


@pytest_asyncio.fixture(scope="module", loop_scope="session")
async def shared(kafka_bootstrap, postgres, worker_db, knowledge_repo):
    llm = ScriptedLLM()
    async with running(kafka_bootstrap, postgres, worker_db, knowledge_repo, llm) as runtime:
        await runtime.wait_until_consuming(WAIT_SECONDS)
        yield kafka_bootstrap, llm


# --- 메시지 -----------------------------------------------------------------------


def scoring_request(question: str, *, knowledge_id: int | None = None) -> tuple[str, dict]:
    return "SCORING_REQUESTED", {
        "sessionId": 1024,
        "qaLogId": 5012,
        "occupation": "ICT",
        "experience": "EXPERIENCED",
        "questionText": question,
        "answerText": "첫 문장입니다. 두 번째 문장입니다.",
        "knowledgeId": knowledge_id,
    }


def report_request(question: str) -> tuple[str, dict]:
    return "REPORT_REQUESTED", {
        "sessionId": 1024,
        "occupation": "ICT",
        "experience": "EXPERIENCED",
        "items": [
            {
                "step": 1,
                "questionType": "MAIN",
                "questionText": question,
                "answerText": "답변",
                "score": 82.46,
                "feedback": "피드백",
            }
        ],
        "intentCounts": {"technology": 1},
        "emotionCounts": {},
    }


async def send(
    bootstrap: str, request: tuple[str, dict], *, partition: int | None = None
) -> tuple[uuid.UUID, bytes]:
    event_type, payload = request
    topic = event_type.lower().replace("_", ".")
    event_id = uuid.uuid4()
    value = envelope(event_type, payload, event_id=event_id, trace_id="trace-request")
    if event_type == "SCORING_REQUESTED":
        assert_contract("events/scoring.requested.schema.json", json.loads(value))
    else:
        assert_contract("events/report.requested.schema.json", json.loads(value))
    await send_raw(bootstrap, topic, value, event_id, partition=partition)
    return event_id, value


async def send_raw(bootstrap, topic, value, event_id, *, partition=None) -> None:
    producer = AIOKafkaProducer(bootstrap_servers=bootstrap)
    await producer.start()
    try:
        await producer.send_and_wait(
            topic,
            value=value,
            key=b"1024",
            headers=input_headers("trace-request", event_id),
            partition=partition,
        )
    finally:
        await producer.stop()


def result_of(request_id: uuid.UUID) -> Callable:
    return lambda record: json.loads(record.value)["payload"]["requestId"] == str(request_id)


def check_result(record, topic: str, request_id: uuid.UUID, status: str) -> dict:
    """계약 스키마, 키, 헤더, 요청과의 연결을 확인하고 payload를 돌려준다."""
    body = json.loads(record.value)
    assert_contract(f"events/{topic}.schema.json", body)
    assert record.key == b"1024"
    assert body["traceId"] == "trace-request"
    assert dict(record.headers) == {
        "X-Trace-Id": b"trace-request",
        "X-Event-Id": body["eventId"].encode(),
        "X-Retry-Count": b"0",
    }
    assert body["payload"]["requestId"] == str(request_id)
    assert body["payload"]["status"] == status
    return body["payload"]


async def wait_until(condition: Callable[[], bool], what: str) -> None:
    deadline = time.monotonic() + WAIT_SECONDS
    while not condition():
        assert time.monotonic() < deadline, f"시간 초과: {what}"
        await asyncio.sleep(0.05)


def publish_failures(caplog) -> int:
    return sum(r.message == "result publish failed, retrying" for r in caplog.records)


# --- 요청 → 결과 ----------------------------------------------------------------------


async def test_scoring_request_is_scored(shared, worker_db):
    bootstrap, llm = shared
    question = f"채점 {uuid.uuid4()}"
    [knowledge_id] = insert_knowledge(
        worker_db.conninfo,
        [
            SeedRow(
                Occupation.SM, Experience.NEW, question, "모범 답안", unit_vector(0), "technology"
            )
        ],
    )
    request_id, _ = await send(bootstrap, scoring_request(question, knowledge_id=knowledge_id))
    [record] = await collect(
        bootstrap, "scoring.finished", result_of(request_id), count=1, linger=1
    )
    payload = check_result(record, "scoring.finished", request_id, "COMPLETED")
    assert payload["qaLogId"] == 5012
    assert payload["score"] == 82.46
    assert payload["intents"] == [
        {"text": "두 번째 문장입니다.", "expression": "", "category": "technology"}
    ]
    assert payload["emotions"] == [
        {"text": "첫 문장입니다.", "expression": "", "category": "neutral"}
    ]
    [request] = [r for r in llm.evaluations if r.question_text == question]
    assert (request.ideal_answer, request.intent_category) == ("모범 답안", "technology")


async def test_report_request_is_generated(shared):
    bootstrap, _ = shared
    request_id, _ = await send(bootstrap, report_request(f"리포트 {uuid.uuid4()}"))
    [record] = await collect(bootstrap, "report.finished", result_of(request_id), count=1, linger=1)
    payload = check_result(record, "report.finished", request_id, "COMPLETED")
    assert payload["categoryScores"] == {
        "expertise": 80,
        "logic": 75,
        "communication": 90,
        "attitude": 85,
    }


REQUESTS = pytest.mark.parametrize(
    ("make_request", "topic", "finished"),
    [
        (scoring_request, "scoring.requested", "scoring.finished"),
        (report_request, "report.requested", "report.finished"),
    ],
    ids=["scoring", "report"],
)


@REQUESTS
async def test_retries_exhausted_sends_dlq_and_failed_result(shared, make_request, topic, finished):
    bootstrap, llm = shared
    question = f"{FAIL_MARKER} {uuid.uuid4()}"
    partition = other_partition(b"1024")
    request_id, value = await send(bootstrap, make_request(question), partition=partition)
    [record] = await collect(bootstrap, finished, result_of(request_id), count=1, linger=1)
    check_result(record, finished, request_id, "FAILED")
    [dlq] = await collect(bootstrap, f"{topic}.dlq", lambda r: r.value == value, count=1)
    assert dlq.partition == partition
    assert dict(dlq.headers)["X-Retry-Count"] == b"3"
    assert llm.calls_for(question) == 4


@REQUESTS
async def test_invalid_request_goes_to_dlq_without_result(shared, make_request, topic, finished):
    bootstrap, llm = shared
    question = f"형식 오류 {uuid.uuid4()}"
    event_type, payload = make_request(question)
    del payload["occupation"]
    event_id = uuid.uuid4()
    value = envelope(event_type, payload, event_id=event_id, trace_id="trace-request")
    await send_raw(bootstrap, topic, value, event_id)
    [dlq] = await collect(bootstrap, f"{topic}.dlq", lambda r: r.value == value, count=1)
    assert dict(dlq.headers)["X-Retry-Count"] == b"0"
    assert await collect(bootstrap, finished, result_of(event_id), count=0, linger=1) == []
    assert llm.calls_for(question) == 0


# --- 토픽이 없는 환경, 발행 장애, 재기동 (브로커를 따로 띄운다) -------------------------------


@pytest.fixture
def bare_broker(postgres) -> str:
    with kafka_container() as bootstrap:
        yield bootstrap


async def test_old_consumers_work_before_new_topics_exist(
    bare_broker, postgres, worker_db, knowledge_repo
):
    """새 토픽이 없어도 옛 Consumer는 처리하고, 토픽이 생기면 새 Consumer가 읽기 시작한다."""
    await create_topics(bare_broker, OLD_TOPICS)
    llm = ScriptedLLM()
    async with running(bare_broker, postgres, worker_db, knowledge_repo, llm) as runtime:
        await wait_until(lambda: len(runtime.workers) == 4, "Consumer 생성")
        old, new = runtime.workers[:2], runtime.workers[2:]
        await wait_until(lambda: all(w.started.is_set() for w in old), "옛 Consumer 기동")
        for topic in ("answer.submitted", "interview.completed"):
            await send_raw(bare_broker, topic, b"broken", uuid.uuid4())
            assert await collect(bare_broker, f"{topic}.dlq", lambda r: True, count=1)
        assert not any(worker.started.is_set() for worker in new)

        await create_topics(bare_broker, [name for name in TOPICS if name not in OLD_TOPICS])
        await wait_until(lambda: all(w.started.is_set() for w in new), "새 Consumer 기동")
        for request, finished in (
            (scoring_request("뒤늦게"), "scoring.finished"),
            (report_request("뒤늦게"), "report.finished"),
        ):
            request_id, _ = await send(bare_broker, request)
            [record] = await collect(bare_broker, finished, result_of(request_id), count=1)
            check_result(record, finished, request_id, "COMPLETED")


@pytest.mark.parametrize("status", ["COMPLETED", "FAILED"])
@REQUESTS
async def test_result_publish_outage_keeps_result_and_offset(
    bare_broker, postgres, worker_db, knowledge_repo, caplog, make_request, topic, finished, status
):
    """결과 토픽이 없어 발행이 계속 실패한다 → 커밋하지 않고 발행만 재시도 → 토픽이 생기면
    결과가 한 번 나가고 커밋된다. LLM을 다시 부르거나 성공을 FAILED로 바꾸지 않는다."""
    group = {"scoring.requested": SCORING_GROUP, "report.requested": REPORT_GROUP}[topic]
    question = "발행 장애" if status == "COMPLETED" else f"{FAIL_MARKER} 발행 장애"
    calls = 1 if status == "COMPLETED" else 4
    await create_topics(bare_broker, [name for name in TOPICS if name != finished])
    llm = ScriptedLLM()

    async with running(bare_broker, postgres, worker_db, knowledge_repo, llm) as runtime:
        await runtime.wait_until_consuming(WAIT_SECONDS)
        request_id, _ = await send(bare_broker, make_request(question), partition=0)
        await wait_until(lambda: publish_failures(caplog) >= 2, "발행 실패 2회")
        assert llm.calls_for(question) == calls
        assert await committed_offsets(bare_broker, group, topic) == {}

        await create_topics(bare_broker, [finished])
        records = await collect(bare_broker, finished, lambda r: True, count=1, linger=2)
        assert len(records) == 1
        check_result(records[0], finished, request_id, status)
        assert llm.calls_for(question) == calls
        assert await committed_offsets(bare_broker, group, topic) == {0: 1}


async def test_shutdown_does_not_commit_and_restart_processes(
    bare_broker, postgres, worker_db, knowledge_repo, caplog
):
    """처리 중 종료, 발행을 기다리는 중 종료 모두 커밋하지 않고 빨리 끝난다. 다시 뜨면 처리한다."""
    await create_topics(bare_broker, [name for name in TOPICS if name != "scoring.finished"])
    request_id = None
    for llm in (ScriptedLLM(hold=asyncio.Event()), ScriptedLLM()):
        async with running(bare_broker, postgres, worker_db, knowledge_repo, llm) as runtime:
            await runtime.wait_until_consuming(WAIT_SECONDS)
            if request_id is None:
                request_id, _ = await send(bare_broker, scoring_request("종료"), partition=0)
            await wait_until(lambda llm=llm: bool(llm.evaluations), "채점 시작")
            if llm.hold is None:
                await wait_until(lambda: publish_failures(caplog) >= 1, "발행 재시도")
            started = time.monotonic()
            await runtime.stop()
            assert time.monotonic() - started < 5
        assert await committed_offsets(bare_broker, SCORING_GROUP, "scoring.requested") == {}

    await create_topics(bare_broker, ["scoring.finished"])
    async with running(bare_broker, postgres, worker_db, knowledge_repo, ScriptedLLM()):
        [record] = await collect(bare_broker, "scoring.finished", lambda r: True, count=1, linger=1)
        check_result(record, "scoring.finished", request_id, "COMPLETED")
        assert await committed_offsets(bare_broker, SCORING_GROUP, "scoring.requested") == {0: 1}

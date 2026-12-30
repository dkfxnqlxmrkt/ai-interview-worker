"""Kafka 런타임 통합 테스트: 실제 Kafka(`apache/kafka:3.8.0`, KRaft) + PostgreSQL(backend Flyway).

- Kafka 컨테이너·토픽은 세션 fixture `kafka_bootstrap`(conftest)이 만든다. 토픽은 Core API처럼
  3파티션이고 브로커 자동 생성은 끈다(Worker가 토픽 자동 생성에 기대지 않는지 확인).
- 런타임은 `build_kafka_runtime`(앱 lifespan과 같은 조립)으로 띄운다. 재시도 간격만 짧게 둔다.
- LLM은 가짜다. 질문에 `[FAIL]`이 들어간 세션은 리포트 생성이 항상 실패한다(DoD 1).
- 토픽을 테스트끼리 공유하므로 출력은 sessionId·값으로 골라 본다.
"""

import asyncio
import json
import uuid
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from decimal import Decimal

import psycopg
import pytest
import pytest_asyncio
from aiokafka import AIOKafkaProducer

from app.consumers.runtime import KafkaRuntime, build_kafka_runtime
from app.llm.base import (
    AnswerEvaluation,
    AnswerEvaluationRequest,
    CategoryScores,
    LLMUnavailableError,
    ReportRequest,
    ReportResult,
)
from tests.contracts import assert_contract
from tests.integration.kafka_support import (
    WAIT_SECONDS,
    collect,
    envelope,
    for_session,
    input_headers,
    other_partition,
    query,
    wait_db,
)

pytestmark = pytest.mark.integration

FAIL_MARKER = "[FAIL]"


# --- 가짜 LLM -------------------------------------------------------------------


class ScriptedLLM:
    """채점은 항상 80점. 리포트는 문항 질문에 FAIL_MARKER가 있으면 항상 실패."""

    def __init__(self) -> None:
        self.evaluate_calls: list[str] = []  # question_text
        self.report_calls: list[str] = []  # 첫 문항 question_text
        self.on_report: dict[str, Callable[[], None]] = {}  # question_text별 생성 중 훅

    async def generate_follow_up(self, request):  # pragma: no cover - 이 테스트에서 안 씀
        raise NotImplementedError

    async def evaluate_answer(self, request: AnswerEvaluationRequest) -> AnswerEvaluation:
        self.evaluate_calls.append(request.question_text)
        return AnswerEvaluation(score=80, feedback="피드백", summary="요약")

    async def generate_report(self, request: ReportRequest) -> ReportResult:
        marker = request.items[0].question_text
        self.report_calls.append(marker)
        if marker in self.on_report:
            self.on_report[marker]()
        if FAIL_MARKER in marker:
            raise LLMUnavailableError("scripted failure")
        return ReportResult(
            category_scores=CategoryScores(expertise=80, logic=75, communication=90, attitude=85),
            overall_feedback="총평",
            strengths=["강점"],
            weaknesses=["약점"],
        )

    async def aclose(self) -> None:
        return None


# --- 런타임 -----------------------------------------------------------------------


@dataclass
class Ctx:
    bootstrap: str
    conninfo: str
    llm: ScriptedLLM
    runtime: KafkaRuntime
    producer: AIOKafkaProducer


@pytest_asyncio.fixture(scope="module", loop_scope="session")
async def ctx(kafka_bootstrap, postgres, pool) -> AsyncIterator[Ctx]:
    settings = postgres.settings(
        kafka_bootstrap_servers=kafka_bootstrap,
        kafka_consumers_enabled=True,
        kafka_retry_initial_seconds=0.05,
        kafka_retry_multiplier=2,
        kafka_retry_max_attempts=3,
        report_pending_wait_seconds=0,
        report_pending_poll_seconds=0.05,
    )
    llm = ScriptedLLM()
    runtime = build_kafka_runtime(settings, pool, llm, poll_timeout_ms=200)
    producer = AIOKafkaProducer(bootstrap_servers=kafka_bootstrap)
    await producer.start()
    await runtime.start()
    try:
        await runtime.wait_until_consuming(WAIT_SECONDS)
        yield Ctx(kafka_bootstrap, postgres.conninfo, llm, runtime, producer)
    finally:
        await runtime.stop()
        await producer.stop()


# --- 시드·조회 ----------------------------------------------------------------------


def seed_session(
    conninfo: str, questions: list[str], *, statuses: list[str], scores: list[str | None]
) -> tuple[int, int, list[int]]:
    """(user_idx, session_idx, [qa_idx...]). 세션은 ANALYZING(Core API finish 이후)."""
    with psycopg.connect(conninfo, autocommit=True) as conn:
        user_idx = conn.execute(
            "INSERT INTO users (name, email) VALUES (%s, %s) RETURNING idx",
            ("테스트", f"{uuid.uuid4()}@example.com"),
        ).fetchone()[0]
        session_idx = conn.execute(
            "INSERT INTO interview_sessions (user_idx, occupation, experience, status) "
            "VALUES (%s, 'ICT', 'NEW', 'ANALYZING') RETURNING idx",
            (user_idx,),
        ).fetchone()[0]
        qa_ids = []
        for step, (question, status, score) in enumerate(
            zip(questions, statuses, scores, strict=True), start=1
        ):
            qa_ids.append(
                conn.execute(
                    "INSERT INTO interview_qa_logs (session_idx, step, question_type, "
                    "question_text, answer_text, analysis_status, score, ai_feedback) "
                    "VALUES (%s, %s, 'MAIN', %s, %s, %s, %s, %s) RETURNING idx",
                    (
                        session_idx,
                        step,
                        question,
                        f"답변 {step}",
                        status,
                        Decimal(score) if score else None,
                        "기존 피드백" if score else None,
                    ),
                ).fetchone()[0]
            )
    return user_idx, session_idx, qa_ids


async def send(ctx: Ctx, topic: str, value: bytes, key: bytes, headers, partition=None):
    return await ctx.producer.send_and_wait(
        topic, value=value, key=key, headers=headers, partition=partition
    )


def completed_payload(user_idx: int, session_idx: int, total: int) -> dict:
    return {
        "sessionId": session_idx,
        "userId": user_idx,
        "occupation": "ICT",
        "experience": "NEW",
        "totalQuestions": total,
    }


# --- 테스트 ---------------------------------------------------------------------------


async def test_answer_then_completed_produces_report_and_publishes(ctx: Ctx):
    """정상 흐름: answer.submitted → 문항 COMPLETED, interview.completed → 리포트·세션 COMPLETED·
    report.generated(COMPLETED, 키 userId, 헤더 3종, camelCase 본문)."""
    questions = [f"정상 질문 {uuid.uuid4()}", "정상 질문 2"]
    user_idx, session_idx, qa_ids = seed_session(
        ctx.conninfo, questions, statuses=["PENDING", "PENDING"], scores=[None, None]
    )
    key = str(session_idx).encode()

    answer_event_ids = []
    for step, qa_idx in enumerate(qa_ids, start=1):
        event_id = uuid.uuid4()
        answer_event_ids.append(event_id)
        payload = {
            "sessionId": session_idx,
            "userId": user_idx,
            "qaLogId": qa_idx,
            "step": step,
            "occupation": "ICT",
            "experience": "NEW",
            "questionText": questions[step - 1],
            "answerText": f"답변 {step}",
        }
        value = envelope("ANSWER_SUBMITTED", payload, event_id=event_id, trace_id="trace-ans")
        await send(ctx, "answer.submitted", value, key, input_headers("trace-ans", event_id))

    await wait_db(
        ctx.conninfo,
        "SELECT analysis_status, score FROM interview_qa_logs WHERE session_idx = %s ORDER BY step",
        (session_idx,),
        [("COMPLETED", Decimal("80.00")), ("COMPLETED", Decimal("80.00"))],
    )
    for event_id in answer_event_ids:
        assert query(
            ctx.conninfo,
            "SELECT consumer_group FROM processed_events WHERE event_id = %s",
            (event_id,),
        ) == [("ai-answer-analyzer",)]

    completed_id = uuid.uuid4()
    trace_id = "trace-complete-1"
    value = envelope(
        "INTERVIEW_COMPLETED",
        completed_payload(user_idx, session_idx, 2),
        event_id=completed_id,
        trace_id=trace_id,
    )
    await send(ctx, "interview.completed", value, key, input_headers(trace_id, completed_id))

    [published] = await collect(
        ctx.bootstrap, "report.generated", for_session(session_idx), count=1
    )
    [(report_idx, total_score)] = query(
        ctx.conninfo,
        "SELECT idx, total_score FROM interview_reports WHERE session_idx = %s",
        (session_idx,),
    )
    assert total_score == Decimal("80.00")
    [(status, completed_at)] = query(
        ctx.conninfo,
        "SELECT status, completed_at FROM interview_sessions WHERE idx = %s",
        (session_idx,),
    )
    assert status == "COMPLETED"
    assert completed_at is not None

    assert published.key == str(user_idx).encode()
    body = json.loads(published.value)
    assert_contract("events/report.generated.schema.json", body)
    assert set(body) == {"eventId", "traceId", "eventType", "occurredAt", "payload"}
    assert body["eventType"] == "REPORT_GENERATED"
    assert body["traceId"] == trace_id
    assert body["occurredAt"].endswith("+09:00")
    assert body["payload"] == {
        "sessionId": session_idx,
        "userId": user_idx,
        "reportId": report_idx,
        "totalScore": 80.0,
        "status": "COMPLETED",
    }
    headers = dict(published.headers)
    assert headers == {
        "X-Trace-Id": trace_id.encode(),
        "X-Event-Id": body["eventId"].encode(),
        "X-Retry-Count": b"0",
    }
    assert query(
        ctx.conninfo,
        "SELECT consumer_group FROM processed_events WHERE event_id = %s",
        (completed_id,),
    ) == [("ai-report-generator",)]


async def test_duplicate_interview_completed_is_processed_once(ctx: Ctx):
    """같은 이벤트 2번 → 리포트 1개, LLM 리포트 호출 1번, 발행 eventId는 같다(재발행)."""
    marker = f"중복 질문 {uuid.uuid4()}"
    user_idx, session_idx, _ = seed_session(
        ctx.conninfo, [marker], statuses=["COMPLETED"], scores=["70"]
    )
    key = str(session_idx).encode()
    event_id = uuid.uuid4()
    value = envelope(
        "INTERVIEW_COMPLETED",
        completed_payload(user_idx, session_idx, 1),
        event_id=event_id,
        trace_id="trace-dup",
    )
    for _ in range(2):
        await send(ctx, "interview.completed", value, key, input_headers("trace-dup", event_id))

    published = await collect(
        ctx.bootstrap, "report.generated", for_session(session_idx), count=2, linger=1.0
    )
    assert len(published) == 2
    event_ids = {json.loads(record.value)["eventId"] for record in published}
    assert len(event_ids) == 1
    assert {json.loads(record.value)["payload"]["status"] for record in published} == {"COMPLETED"}
    assert query(
        ctx.conninfo,
        "SELECT count(*) FROM interview_reports WHERE session_idx = %s",
        (session_idx,),
    ) == [(1,)]
    assert ctx.llm.report_calls.count(marker) == 1


async def test_report_llm_failure_goes_to_dlq_after_retries_and_fails_session(ctx: Ctx):
    """DoD 1: 리포트 LLM이 계속 실패 → 4번 시도 후 interview.completed.dlq(같은 파티션,
    X-Retry-Count: 3) + 세션 FAILED + report.generated(FAILED, reportId·totalScore null)."""
    marker = f"{FAIL_MARKER} 실패 질문 {uuid.uuid4()}"
    user_idx, session_idx, _ = seed_session(
        ctx.conninfo, [marker], statuses=["COMPLETED"], scores=["70"]
    )
    key = str(session_idx).encode()
    partition = other_partition(key)
    event_id = uuid.uuid4()
    trace_id = "trace-dlq-1"
    value = envelope(
        "INTERVIEW_COMPLETED",
        completed_payload(user_idx, session_idx, 1),
        event_id=event_id,
        trace_id=trace_id,
    )
    await send(
        ctx,
        "interview.completed",
        value,
        key,
        input_headers(trace_id, event_id),
        partition=partition,
    )

    [dlq] = await collect(
        ctx.bootstrap, "interview.completed.dlq", lambda r: r.value == value, count=1
    )
    assert dlq.partition == partition
    assert dlq.key == key
    headers = dict(dlq.headers)
    assert headers["X-Retry-Count"] == b"3"
    assert headers["X-Trace-Id"] == trace_id.encode()
    assert headers["X-Event-Id"] == str(event_id).encode()
    assert ctx.llm.report_calls.count(marker) == 4  # 첫 시도 + 재시도 3회

    [failed] = await collect(ctx.bootstrap, "report.generated", for_session(session_idx), count=1)
    body = json.loads(failed.value)
    assert_contract("events/report.generated.schema.json", body)
    assert body["payload"] == {
        "sessionId": session_idx,
        "userId": user_idx,
        "reportId": None,
        "totalScore": None,
        "status": "FAILED",
    }
    assert failed.key == str(user_idx).encode()
    await wait_db(
        ctx.conninfo,
        "SELECT status FROM interview_sessions WHERE idx = %s",
        (session_idx,),
        [("FAILED",)],
    )
    assert query(
        ctx.conninfo,
        "SELECT count(*) FROM interview_reports WHERE session_idx = %s",
        (session_idx,),
    ) == [(0,)]


async def test_user_deleted_during_report_generation_is_skipped(ctx: Ctx):
    """리포트 LLM 호출 중 회원 탈퇴로 세션 삭제 → 저장은 FK 위반으로 실패하고, 재시도에서 건너뛴다.
    processed_events는 건너뛸 때만 남는다(DLQ 경로는 기록하지 않는다)."""
    marker = f"탈퇴 질문 {uuid.uuid4()}"
    user_idx, session_idx, _ = seed_session(
        ctx.conninfo, [marker], statuses=["COMPLETED"], scores=["70"]
    )

    def withdraw() -> None:
        with psycopg.connect(ctx.conninfo, autocommit=True) as conn:
            conn.execute("DELETE FROM interview_sessions WHERE user_idx = %s", (user_idx,))

    ctx.llm.on_report[marker] = withdraw
    event_id = uuid.uuid4()
    value = envelope(
        "INTERVIEW_COMPLETED",
        completed_payload(user_idx, session_idx, 1),
        event_id=event_id,
        trace_id="trace-withdraw",
    )
    await send(
        ctx,
        "interview.completed",
        value,
        str(session_idx).encode(),
        input_headers("trace-withdraw", event_id),
    )

    await wait_db(
        ctx.conninfo,
        "SELECT consumer_group FROM processed_events WHERE event_id = %s",
        (event_id,),
        [("ai-report-generator",)],
    )
    assert ctx.llm.report_calls.count(marker) == 1
    assert query(
        ctx.conninfo,
        "SELECT count(*) FROM interview_reports WHERE session_idx = %s",
        (session_idx,),
    ) == [(0,)]


async def test_broken_json_goes_to_dlq_without_retry(ctx: Ctx):
    value = f'{{"broken": "{uuid.uuid4()}"'.encode()  # 닫히지 않은 JSON
    key = b"990001"
    partition = other_partition(key)
    trace_id = "trace-broken"
    await send(
        ctx,
        "interview.completed",
        value,
        key,
        input_headers(trace_id, "not-a-uuid"),
        partition=partition,
    )

    [dlq] = await collect(
        ctx.bootstrap, "interview.completed.dlq", lambda r: r.value == value, count=1
    )
    assert dlq.partition == partition
    assert dlq.key == key
    assert dict(dlq.headers)["X-Retry-Count"] == b"0"
    assert dict(dlq.headers)["X-Trace-Id"] == trace_id.encode()


async def test_broken_answer_event_goes_to_answer_dlq(ctx: Ctx):
    """필수 필드 누락(계약 위반)도 재시도 없이 answer.submitted.dlq."""
    event_id = uuid.uuid4()
    value = envelope(
        "ANSWER_SUBMITTED", {"sessionId": 1}, event_id=event_id, trace_id="trace-missing"
    )
    await send(ctx, "answer.submitted", value, b"1", input_headers("trace-missing", event_id))
    [dlq] = await collect(
        ctx.bootstrap, "answer.submitted.dlq", lambda r: r.value == value, count=1
    )
    assert dict(dlq.headers)["X-Retry-Count"] == b"0"


async def test_answer_event_with_mismatched_session_does_not_fail_question(ctx: Ctx):
    """qaLogId가 다른 세션의 문항(계약 위반) → 재시도 없이 answer.submitted.dlq.
    DLQ 훅은 계약 위반이면 실행하지 않으므로 그 문항(ANALYZING)은 FAILED가 되지 않는다."""
    marker = f"세션 불일치 {uuid.uuid4()}"
    user_idx, _, [qa_idx] = seed_session(
        ctx.conninfo, [marker], statuses=["ANALYZING"], scores=[None]
    )
    _, other_session, _ = seed_session(ctx.conninfo, [], statuses=[], scores=[])
    event_id = uuid.uuid4()
    value = envelope(
        "ANSWER_SUBMITTED",
        {
            "sessionId": other_session,
            "userId": user_idx,
            "qaLogId": qa_idx,
            "step": 1,
            "occupation": "ICT",
            "experience": "NEW",
            "questionText": marker,
            "answerText": "답변",
        },
        event_id=event_id,
        trace_id="trace-mismatch",
    )
    key = str(other_session).encode()
    await send(ctx, "answer.submitted", value, key, input_headers("trace-mismatch", event_id))

    [dlq] = await collect(
        ctx.bootstrap, "answer.submitted.dlq", lambda r: r.value == value, count=1
    )
    assert dict(dlq.headers)["X-Retry-Count"] == b"0"
    await asyncio.sleep(0.5)  # 훅이 돌았다면 반영될 시간
    assert query(
        ctx.conninfo, "SELECT analysis_status FROM interview_qa_logs WHERE idx = %s", (qa_idx,)
    ) == [("ANALYZING",)]
    assert marker not in ctx.llm.evaluate_calls

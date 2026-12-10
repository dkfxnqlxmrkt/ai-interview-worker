"""DoD 2: 마지막 답변(`answer.submitted`)과 종료 이벤트(`interview.completed`)가 거의 동시에 올 때
실제 Consumer 두 개(`ai-answer-analyzer`, `ai-report-generator`)가 누락 없이 리포트를 만드는지 본다.

- Kafka(세션 fixture) + PostgreSQL(backend Flyway). 런타임은 `build_kafka_runtime`(lifespan과
  같은 조립)으로 띄우고, 레이스 가드 대기·재시도 간격만 짧게 준다.
- 가짜 LLM은 문항 질문 문자열(테스트마다 uuid 표식)로 규칙을 찾아 지연·실패·점수를 정한다.
  채점 요청의 질문은 DB 값이므로 시드한 question_text가 그대로 온다.
- 공통 확인(`assert_report_complete`): 리포트 1개, total_score = 채점 문항 평균(HALF_UP),
  SKIPPED 제외, 세션 COMPLETED, report.generated(COMPLETED) eventId 동일, 문항 COMPLETED,
  Core API 소유 컬럼 불변.
"""

import asyncio
import json
import time
import uuid
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, field
from decimal import ROUND_HALF_UP, Decimal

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

ANSWER_GROUP = "ai-answer-analyzer"
REPORT_GROUP = "ai-report-generator"
PENDING_WAIT_SECONDS = 2.0  # 레이스 가드 최대 대기 (운영 기본 60초)
NONEXISTENT_KNOWLEDGE_IDX = 987_654_321  # FK 없는 논리 참조 — 없는 idx여도 실패하면 안 된다


# --- 가짜 LLM -------------------------------------------------------------------


@dataclass
class Rule:
    """질문 문자열에 marker가 들어간 문항의 채점 규칙. 호출 순서대로 소비한다."""

    fail_times: int = 0  # 처음 n번은 LLMUnavailableError
    delays: list[float] = field(default_factory=list)  # 성공 호출의 지연(초)
    scores: list[float] = field(default_factory=list)


@dataclass
class EvalCall:
    question_text: str
    started: float
    finished: float | None = None


@dataclass
class ReportCall:
    at: float
    items: list[tuple[int, str, float]]  # (step, question_text, score)


class RaceLLM:
    def __init__(self) -> None:
        self.rules: dict[str, Rule] = {}
        self.evaluate_calls: list[EvalCall] = []
        self.report_calls: list[ReportCall] = []

    async def generate_follow_up(self, request):  # pragma: no cover - 이 테스트에서 안 씀
        raise NotImplementedError

    def _rule(self, question_text: str) -> Rule:
        for marker, rule in self.rules.items():
            if marker == question_text:
                return rule
        raise AssertionError(f"규칙이 없는 문항이 채점됐다: {question_text}")

    async def evaluate_answer(self, request: AnswerEvaluationRequest) -> AnswerEvaluation:
        call = EvalCall(request.question_text, time.monotonic())
        self.evaluate_calls.append(call)
        rule = self._rule(request.question_text)
        if rule.fail_times > 0:
            rule.fail_times -= 1
            call.finished = time.monotonic()
            raise LLMUnavailableError("scripted evaluation failure")
        delay = rule.delays.pop(0) if rule.delays else 0.0
        score = rule.scores.pop(0)
        if delay:
            await asyncio.sleep(delay)
        call.finished = time.monotonic()
        return AnswerEvaluation(score=score, feedback="피드백", summary="요약")

    async def generate_report(self, request: ReportRequest) -> ReportResult:
        self.report_calls.append(
            ReportCall(
                time.monotonic(),
                [(item.step, item.question_text, item.score) for item in request.items],
            )
        )
        return ReportResult(
            category_scores=CategoryScores(expertise=80, logic=75, communication=90, attitude=85),
            overall_feedback="총평",
            strengths=["강점"],
            weaknesses=["약점"],
        )

    async def aclose(self) -> None:
        return None

    def evaluations_of(self, question_text: str) -> list[EvalCall]:
        return [call for call in self.evaluate_calls if call.question_text == question_text]

    def reports_of(self, marker: str) -> list[ReportCall]:
        return [call for call in self.report_calls if any(marker in item[1] for item in call.items)]


# --- 런타임 -----------------------------------------------------------------------


@dataclass
class Ctx:
    bootstrap: str
    conninfo: str
    llm: RaceLLM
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
        report_pending_wait_seconds=PENDING_WAIT_SECONDS,
        report_pending_poll_seconds=0.05,
    )
    llm = RaceLLM()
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


# --- 시드 ---------------------------------------------------------------------------


@dataclass(frozen=True)
class QaSeed:
    status: str  # PENDING / COMPLETED / FAILED / SKIPPED
    score: str | None = None  # 이미 채점된 문항의 점수
    question_type: str = "MAIN"


@dataclass(frozen=True)
class Seeded:
    user_idx: int
    session_idx: int
    qa_ids: list[int]
    questions: list[str]  # step 순서

    @property
    def key(self) -> bytes:
        return str(self.session_idx).encode()


def seed_session(
    conninfo: str, marker: str, items: Sequence[QaSeed], *, session_status: str = "ANALYZING"
) -> Seeded:
    """Core API finish 이후 상태를 만든다. SKIPPED 문항은 미답변(answer_text NULL)."""
    with psycopg.connect(conninfo, autocommit=True) as conn:
        user_idx = conn.execute(
            "INSERT INTO users (name, email) VALUES (%s, %s) RETURNING idx",
            ("테스트", f"{uuid.uuid4()}@example.com"),
        ).fetchone()[0]
        session_idx = conn.execute(
            "INSERT INTO interview_sessions (user_idx, occupation, experience, status, "
            "finished_at) VALUES (%s, 'ICT', 'NEW', %s, NOW() - INTERVAL '1 minute') "
            "RETURNING idx",
            (user_idx, session_status),
        ).fetchone()[0]
        qa_ids, questions = [], []
        for step, item in enumerate(items, start=1):
            question = f"{marker} 질문 {step}"
            answered = item.status != "SKIPPED"
            qa_ids.append(
                conn.execute(
                    "INSERT INTO interview_qa_logs (session_idx, step, question_type, "
                    "question_text, question_word_count, knowledge_idx, answer_text, "
                    "answer_word_count, answer_time_sec, analysis_status, score, ai_feedback) "
                    "VALUES (%s, %s, %s, %s, 3, %s, %s, %s, %s, %s, %s, %s) RETURNING idx",
                    (
                        session_idx,
                        step,
                        item.question_type,
                        question,
                        NONEXISTENT_KNOWLEDGE_IDX,
                        f"답변 {step}" if answered else None,
                        2 if answered else 0,
                        30 + step if answered else 0,
                        item.status,
                        Decimal(item.score) if item.score else None,
                        "기존 피드백" if item.score else None,
                    ),
                ).fetchone()[0]
            )
            questions.append(question)
    return Seeded(user_idx, session_idx, qa_ids, questions)


def core_owned_snapshot(conninfo: str, session_idx: int) -> tuple[list[tuple], list[tuple]]:
    """Core API 소유 컬럼(contracts.md 3장). Worker 처리 전후에 같아야 한다."""
    session = query(
        conninfo,
        "SELECT user_idx, occupation, experience, created_at, finished_at "
        "FROM interview_sessions WHERE idx = %s",
        (session_idx,),
    )
    qa = query(
        conninfo,
        "SELECT idx, step, question_type, question_text, question_word_count, knowledge_idx, "
        "answer_text, answer_word_count, answer_time_sec, created_at "
        "FROM interview_qa_logs WHERE session_idx = %s ORDER BY step",
        (session_idx,),
    )
    return session, qa


# --- 메시지 -------------------------------------------------------------------------


def answer_message(seeded: Seeded, step: int) -> tuple[uuid.UUID, bytes]:
    event_id = uuid.uuid4()
    payload = {
        "sessionId": seeded.session_idx,
        "userId": seeded.user_idx,
        "qaLogId": seeded.qa_ids[step - 1],
        "step": step,
        "occupation": "ICT",
        "experience": "NEW",
        "questionText": seeded.questions[step - 1],
        "answerText": f"답변 {step}",
    }
    return event_id, envelope("ANSWER_SUBMITTED", payload, event_id=event_id, trace_id="t-ans")


def completed_message(seeded: Seeded, total: int) -> tuple[uuid.UUID, bytes]:
    event_id = uuid.uuid4()
    payload = {
        "sessionId": seeded.session_idx,
        "userId": seeded.user_idx,
        "occupation": "ICT",
        "experience": "NEW",
        "totalQuestions": total,
    }
    return event_id, envelope(
        "INTERVIEW_COMPLETED", payload, event_id=event_id, trace_id="t-complete"
    )


async def send(ctx: Ctx, topic: str, key: bytes, event: tuple[uuid.UUID, bytes], **kw):
    event_id, value = event
    return await ctx.producer.send_and_wait(
        topic, value=value, key=key, headers=input_headers("t-test", event_id), **kw
    )


async def send_together(ctx: Ctx, seeded: Seeded, answer, completed) -> None:
    """마지막 answer.submitted와 interview.completed를 거의 동시에 발행한다."""
    await asyncio.gather(
        send(ctx, "answer.submitted", seeded.key, answer),
        send(ctx, "interview.completed", seeded.key, completed),
    )


def processed_groups(conninfo: str, event_id: uuid.UUID) -> list[str]:
    rows = query(
        conninfo, "SELECT consumer_group FROM processed_events WHERE event_id = %s", (event_id,)
    )
    return [row[0] for row in rows]


def half_up_average(scores: Sequence[str]) -> Decimal:
    values = [Decimal(score) for score in scores]
    return (sum(values, Decimal(0)) / len(values)).quantize(Decimal("0.01"), ROUND_HALF_UP)


# --- 공통 확인 ------------------------------------------------------------------------


async def assert_report_complete(
    ctx: Ctx,
    seeded: Seeded,
    *,
    expected_scores: dict[int, str],  # step → 저장돼야 할 점수 (SKIPPED 제외 전체)
    skipped_steps: Sequence[int],
    completed_event_id: uuid.UUID,
    before: tuple[list[tuple], list[tuple]],
    marker: str,
) -> list:
    published = await collect(
        ctx.bootstrap, "report.generated", for_session(seeded.session_idx), count=1, linger=0.5
    )
    expected_total = half_up_average(list(expected_scores.values()))

    # 리포트 1개, total_score = 채점 문항 평균(HALF_UP)
    [(report_idx, total_score)] = query(
        ctx.conninfo,
        "SELECT idx, total_score FROM interview_reports WHERE session_idx = %s",
        (seeded.session_idx,),
    )
    assert total_score == expected_total

    # 세션 COMPLETED
    [(status, completed_at)] = query(
        ctx.conninfo,
        "SELECT status, completed_at FROM interview_sessions WHERE idx = %s",
        (seeded.session_idx,),
    )
    assert status == "COMPLETED"
    assert completed_at is not None

    # report.generated(COMPLETED) 1건 이상, 모두 같은 eventId·같은 리포트
    assert published
    bodies = [json.loads(record.value) for record in published]
    assert len({body["eventId"] for body in bodies}) == 1
    for record, body in zip(published, bodies, strict=True):
        assert record.key == str(seeded.user_idx).encode()
        assert body["payload"] == {
            "sessionId": seeded.session_idx,
            "userId": seeded.user_idx,
            "reportId": report_idx,
            "totalScore": float(expected_total),
            "status": "COMPLETED",
        }

    # 문항: SKIPPED는 그대로, 나머지는 COMPLETED + 기대 점수
    rows = query(
        ctx.conninfo,
        "SELECT step, analysis_status, score FROM interview_qa_logs "
        "WHERE session_idx = %s ORDER BY step",
        (seeded.session_idx,),
    )
    for step, analysis_status, score in rows:
        if step in skipped_steps:
            assert (analysis_status, score) == ("SKIPPED", None)
        else:
            assert (analysis_status, score) == ("COMPLETED", Decimal(expected_scores[step]))

    # 리포트 LLM 입력: 한 번, SKIPPED 제외, 저장된 점수와 같은 점수
    [report_call] = ctx.llm.reports_of(marker)
    assert [(step, score) for step, _, score in report_call.items] == [
        (step, float(Decimal(score))) for step, score in sorted(expected_scores.items())
    ]

    assert processed_groups(ctx.conninfo, completed_event_id) == [REPORT_GROUP]
    assert core_owned_snapshot(ctx.conninfo, seeded.session_idx) == before
    return published


# --- 테스트 ---------------------------------------------------------------------------


@pytest.mark.parametrize("completed_lead", [0.0, 0.5], ids=["simultaneous", "completed_first"])
async def test_race_answer_scored_while_report_worker_waits(ctx: Ctx, completed_lead: float):
    """(a) 마지막 답변 채점(LLM 0.6초 지연)이 리포트 워커의 레이스 가드 대기 중에 끝난다
    → 리포트에 그 문항 점수 포함, 문항 채점은 answer Consumer의 1회뿐.
    completed_first: 종료 이벤트를 0.5초 먼저 보내 리포트 워커가 확실히 대기 중일 때 답변이 온다."""
    marker = f"레이스A-{uuid.uuid4()}"
    seeded = seed_session(
        ctx.conninfo,
        marker,
        [
            QaSeed("COMPLETED", "70.00"),
            QaSeed("PENDING", question_type="FOLLOW_UP"),  # 마지막 답변
            QaSeed("SKIPPED"),  # 미답변
        ],
    )
    last_question = seeded.questions[1]
    ctx.llm.rules[last_question] = Rule(delays=[0.6], scores=[85.01])
    before = core_owned_snapshot(ctx.conninfo, seeded.session_idx)

    answer = answer_message(seeded, 2)
    completed = completed_message(seeded, 2)
    if completed_lead:
        await send(ctx, "interview.completed", seeded.key, completed)
        await asyncio.sleep(completed_lead)
        await send(ctx, "answer.submitted", seeded.key, answer)
    else:
        await send_together(ctx, seeded, answer, completed)

    await assert_report_complete(
        ctx,
        seeded,
        expected_scores={1: "70.00", 2: "85.01"},  # 평균 77.505 → HALF_UP 77.51
        skipped_steps=[3],
        completed_event_id=completed[0],
        before=before,
        marker=marker,
    )
    [evaluation] = ctx.llm.evaluations_of(last_question)  # 직접 채점 없음
    [report_call] = ctx.llm.reports_of(marker)
    assert evaluation.finished is not None
    assert report_call.at >= evaluation.finished  # 채점이 끝난 뒤에야 리포트를 만들었다
    assert processed_groups(ctx.conninfo, answer[0]) == [ANSWER_GROUP]


async def test_race_lost_answer_event_is_scored_by_report_worker(ctx: Ctx):
    """(b) 마지막 answer.submitted가 유실됐다(발행하지 않음) → 최대 대기 후 리포트 워커가
    PENDING 문항을 직접 채점해 리포트를 만든다."""
    marker = f"유실B-{uuid.uuid4()}"
    seeded = seed_session(
        ctx.conninfo,
        marker,
        [QaSeed("COMPLETED", "90.00"), QaSeed("PENDING"), QaSeed("SKIPPED")],
    )
    lost_question = seeded.questions[1]
    ctx.llm.rules[lost_question] = Rule(scores=[64.99])
    before = core_owned_snapshot(ctx.conninfo, seeded.session_idx)

    completed = completed_message(seeded, 2)
    started = time.monotonic()
    await send(ctx, "interview.completed", seeded.key, completed)

    await assert_report_complete(
        ctx,
        seeded,
        expected_scores={1: "90.00", 2: "64.99"},  # 평균 77.495 → HALF_UP 77.50
        skipped_steps=[3],
        completed_event_id=completed[0],
        before=before,
        marker=marker,
    )
    [evaluation] = ctx.llm.evaluations_of(lost_question)
    # 레이스 가드가 최대 대기 시간을 기다린 뒤 직접 채점했다
    assert evaluation.started - started >= PENDING_WAIT_SECONDS - 0.1


async def test_race_failed_answer_from_dlq_is_rescored_with_concurrent_last_answer(ctx: Ctx):
    """(c) DoD 1(answer 쪽) + DoD 2: 2번 문항 채점이 계속 실패 → 재시도 3회 후
    answer.submitted.dlq(같은 파티션, X-Retry-Count: 3) + 문항 FAILED.
    이어서 마지막 답변(3번)과 종료 이벤트를 동시에 보내면, 리포트 워커가 3번 채점을 기다리고
    FAILED인 2번을 재채점해 누락 없이 리포트를 만든다."""
    marker = f"실패C-{uuid.uuid4()}"
    seeded = seed_session(
        ctx.conninfo,
        marker,
        [QaSeed("COMPLETED", "80.00"), QaSeed("PENDING"), QaSeed("PENDING"), QaSeed("SKIPPED")],
    )
    failing, last = seeded.questions[1], seeded.questions[2]
    ctx.llm.rules[failing] = Rule(fail_times=4, scores=[66.67])
    ctx.llm.rules[last] = Rule(delays=[0.3], scores=[71.33])
    before = core_owned_snapshot(ctx.conninfo, seeded.session_idx)

    # 1단계: 2번 답변 → 4번 시도(첫 시도 + 재시도 3회) 모두 실패 → DLQ
    failing_answer = answer_message(seeded, 2)
    partition = other_partition(seeded.key)
    await send(ctx, "answer.submitted", seeded.key, failing_answer, partition=partition)
    [dlq] = await collect(
        ctx.bootstrap, "answer.submitted.dlq", lambda r: r.value == failing_answer[1], count=1
    )
    assert dlq.partition == partition
    assert dlq.key == seeded.key
    assert dict(dlq.headers)["X-Retry-Count"] == b"3"
    assert dict(dlq.headers)["X-Event-Id"] == str(failing_answer[0]).encode()
    await wait_db(
        ctx.conninfo,
        "SELECT analysis_status, score FROM interview_qa_logs WHERE idx = %s",
        (seeded.qa_ids[1],),
        [("FAILED", None)],
    )
    assert len(ctx.llm.evaluations_of(failing)) == 4
    assert processed_groups(ctx.conninfo, failing_answer[0]) == []  # 처리 완료로 기록하지 않는다

    # 2단계: 마지막 답변 + 종료 이벤트 동시 발행
    last_answer = answer_message(seeded, 3)
    completed = completed_message(seeded, 3)
    await send_together(ctx, seeded, last_answer, completed)

    await assert_report_complete(
        ctx,
        seeded,
        expected_scores={1: "80.00", 2: "66.67", 3: "71.33"},  # 218/3 → 72.67
        skipped_steps=[4],
        completed_event_id=completed[0],
        before=before,
        marker=marker,
    )
    assert len(ctx.llm.evaluations_of(failing)) == 5  # 실패 4회 + 리포트 워커 재채점 1회
    assert len(ctx.llm.evaluations_of(last)) == 1  # answer Consumer만 채점
    assert processed_groups(ctx.conninfo, last_answer[0]) == [ANSWER_GROUP]


async def test_race_slow_answer_scoring_after_deadline_keeps_one_score(ctx: Ctx):
    """(d) 답변 채점이 레이스 가드 최대 대기보다 오래 걸린다 → 리포트 워커가 ANALYZING 문항을
    직접 채점해 리포트를 만들고, 늦게 끝난 answer Consumer의 결과는 저장되지 않는다.
    문항 점수와 리포트 total_score가 서로 어긋나지 않는다."""
    marker = f"지연D-{uuid.uuid4()}"
    seeded = seed_session(ctx.conninfo, marker, [QaSeed("COMPLETED", "60.00"), QaSeed("PENDING")])
    slow = seeded.questions[1]
    # 첫 호출(answer Consumer)은 대기 시간보다 길게, 두 번째(리포트 워커 직접 채점)는 바로
    ctx.llm.rules[slow] = Rule(delays=[PENDING_WAIT_SECONDS + 1.5, 0.0], scores=[10.0, 95.5])
    before = core_owned_snapshot(ctx.conninfo, seeded.session_idx)

    answer = answer_message(seeded, 2)
    completed = completed_message(seeded, 2)
    await send_together(ctx, seeded, answer, completed)

    await assert_report_complete(
        ctx,
        seeded,
        expected_scores={1: "60.00", 2: "95.50"},
        skipped_steps=[],
        completed_event_id=completed[0],
        before=before,
        marker=marker,
    )
    # answer Consumer가 늦게 끝나 이벤트를 처리 완료로 기록한 뒤에도 점수는 그대로다
    await wait_db(
        ctx.conninfo,
        "SELECT consumer_group FROM processed_events WHERE event_id = %s",
        (answer[0],),
        [(ANSWER_GROUP,)],
    )
    assert len(ctx.llm.evaluations_of(slow)) == 2
    assert query(
        ctx.conninfo,
        "SELECT analysis_status, score FROM interview_qa_logs WHERE idx = %s",
        (seeded.qa_ids[1],),
    ) == [("COMPLETED", Decimal("95.50"))]


async def test_failed_session_recovers_and_reissued_event_does_not_regenerate(ctx: Ctx):
    """FAILED(분석 타임아웃) 세션에 interview.completed → 리포트 생성·COMPLETED 복구·발행.
    이미 COMPLETED + 리포트 있는 세션에 새 eventId로 재발행된 interview.completed →
    리포트를 다시 만들지 않고, 이미 알렸으므로 report.generated도 다시 발행하지 않는다."""
    marker = f"복구E-{uuid.uuid4()}"
    seeded = seed_session(
        ctx.conninfo,
        marker,
        [QaSeed("COMPLETED", "88.00"), QaSeed("SKIPPED")],
        session_status="FAILED",
    )
    before = core_owned_snapshot(ctx.conninfo, seeded.session_idx)

    first = completed_message(seeded, 1)
    await send(ctx, "interview.completed", seeded.key, first)
    [published] = await assert_report_complete(
        ctx,
        seeded,
        expected_scores={1: "88.00"},
        skipped_steps=[2],
        completed_event_id=first[0],
        before=before,
        marker=marker,
    )

    second = completed_message(seeded, 1)
    await send(ctx, "interview.completed", seeded.key, second)
    await wait_db(
        ctx.conninfo,
        "SELECT consumer_group FROM processed_events WHERE event_id = %s",
        (second[0],),
        [(REPORT_GROUP,)],
    )
    records = await collect(
        ctx.bootstrap, "report.generated", for_session(seeded.session_idx), count=1, linger=1.0
    )
    assert [record.value for record in records] == [published.value]  # 두 번째 발행 없음
    assert query(
        ctx.conninfo,
        "SELECT count(*) FROM interview_reports WHERE session_idx = %s",
        (seeded.session_idx,),
    ) == [(1,)]
    assert len(ctx.llm.reports_of(marker)) == 1

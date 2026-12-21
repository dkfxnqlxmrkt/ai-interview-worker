"""Kafka Consumer(채점·종합 리포트)용 저장소 (psycopg3 async + raw SQL).

쓰기는 contracts.md 3장 "Worker가 쓰는 것" 범위만 한다.
- `interview_qa_logs`: `score`, `ai_feedback`, `answer_summary`, `answer_intents`,
  `answer_emotions`, `analysis_status` (`question_intents`·`question_emotions`는 쓰지 않는다)
- `interview_reports`: 행 생성
- `interview_sessions`: `status`(→ COMPLETED / FAILED), `completed_at`
- `processed_events`: (event_id, 자기 consumer_group)

상태 변경은 모두 조건부 UPDATE이고 갱신 행 수(1이면 True)를 돌려준다.
트랜잭션으로 묶어야 하는 쓰기(`mark_processed`, `save_analysis`, `insert_report`,
`complete_session`)는 커넥션을 인자로 받는다. 호출부가 `transaction()`으로 경계를 정한다.
그 밖의 메서드는 풀에서 커넥션을 받아 문장 하나를 실행하고 바로 커밋한다.
DDL은 실행하지 않는다.
"""

from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any
from uuid import UUID

from psycopg import AsyncConnection
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

# --- 조회 결과 -------------------------------------------------------------


@dataclass(frozen=True)
class SessionRow:
    idx: int
    user_idx: int
    occupation: str
    experience: str
    status: str


@dataclass(frozen=True)
class QaLogRow:
    """세션 문항 목록의 한 행 (리포트 입력·레이스 가드 판단용)."""

    idx: int
    session_idx: int
    step: int
    question_type: str
    question_text: str
    answer_text: str | None
    score: Decimal | None
    ai_feedback: str | None
    analysis_status: str
    # 저장된 답변 태그 JSONB 원본(배열). NULL이면 None — 집계에서는 빈 목록으로 본다
    answer_intents: Any = None
    answer_emotions: Any = None


@dataclass(frozen=True)
class QaLogForScoring:
    """문항 채점 입력. 세션의 직군·경력과 근거 지식의 모범 답안(없을 수 있음)을 함께 읽는다."""

    idx: int
    session_idx: int
    step: int
    question_type: str
    question_text: str
    answer_text: str | None
    analysis_status: str
    occupation: str
    experience: str
    ideal_answer: str | None
    # 근거 지식의 intent_category (지식 행이 없거나 NULL이면 None)
    intent_category: str | None = None


class IncompleteReportError(Exception):
    """리포트 필수 값(total_score·category_scores 4개 점수·strengths·weaknesses)이 비어 있다.

    저장(`insert_report`)과 조회(`get_report`)에서 낸다. 이런 리포트로 COMPLETED를 발행하지
    않는다(report.generated 계약: COMPLETED면 reportId·totalScore가 값). 재시도 대상 예외라
    기존 정책대로 3회 재시도 뒤 DLQ, 훅이 세션을 FAILED로 바꾸고 report.generated(FAILED)를
    발행한다. backend V5(NOT NULL) 이후 DB에서는 생기지 않는다.
    """


REPORT_CATEGORY_KEYS = ("expertise", "logic", "communication", "attitude")


@dataclass(frozen=True)
class ReportRow:
    idx: int
    total_score: Decimal


@dataclass(frozen=True)
class InsertedReport:
    """`insert_report` 결과. created=False면 이미 있던 행(재발행 이벤트·동시 처리)이다."""

    idx: int
    total_score: Decimal
    created: bool


@dataclass(frozen=True)
class AnalysisValues:
    """`save_analysis`에 쓰는 값. score는 소수 둘째 자리(DECIMAL(5,2))로 맞춰 넘긴다."""

    score: Decimal
    ai_feedback: str
    answer_summary: str
    # [{"text", "expression": "", "category"}] 형식. 태그가 없으면 빈 목록
    answer_intents: list[dict[str, str]] = field(default_factory=list)
    answer_emotions: list[dict[str, str]] = field(default_factory=list)


@dataclass(frozen=True)
class NewReport:
    session_idx: int
    total_score: Decimal
    category_scores: Mapping[str, float]
    overall_feedback: str
    strengths: list[str]
    weaknesses: list[str]


def ensure_report_complete(report: NewReport) -> None:
    """INSERT 전 가드. 비어 있는 값이 있으면 IncompleteReportError."""
    missing: list[str] = []
    if report.total_score is None:
        missing.append("total_score")
    scores = report.category_scores
    if scores is None:
        missing.append("category_scores")
    else:
        missing.extend(
            f"category_scores.{key}" for key in REPORT_CATEGORY_KEYS if scores.get(key) is None
        )
    if report.strengths is None:
        missing.append("strengths")
    if report.weaknesses is None:
        missing.append("weaknesses")
    if missing:
        raise IncompleteReportError(
            f"report for session {report.session_idx} has null fields: {', '.join(missing)}"
        )


# --- SQL -----------------------------------------------------------------

IS_PROCESSED_SQL = """
SELECT 1 FROM processed_events
WHERE event_id = %(event_id)s AND consumer_group = %(consumer_group)s
"""

MARK_PROCESSED_SQL = """
INSERT INTO processed_events (event_id, consumer_group)
VALUES (%(event_id)s, %(consumer_group)s)
ON CONFLICT DO NOTHING
"""

GET_SESSION_SQL = """
SELECT idx, user_idx, occupation, experience, status
FROM interview_sessions
WHERE idx = %(session_idx)s
"""

# 다음 질문 행은 Core API가 `/questions/next` 응답을 받은 뒤 저장한다
GET_SESSION_PROGRESS_SQL = """
SELECT s.status,
       (SELECT max(q.step) FROM interview_qa_logs q WHERE q.session_idx = s.idx) AS last_step
FROM interview_sessions s
WHERE s.idx = %(session_idx)s
"""

# knowledge_idx는 FK가 없는 논리 참조라 지식 행이 없을 수 있다 → LEFT JOIN
GET_QA_LOG_FOR_SCORING_SQL = """
SELECT q.idx, q.session_idx, q.step, q.question_type, q.question_text, q.answer_text,
       q.analysis_status, s.occupation, s.experience, k.ideal_answer, k.intent_category
FROM interview_qa_logs q
JOIN interview_sessions s ON s.idx = q.session_idx
LEFT JOIN interview_knowledge k ON k.idx = q.knowledge_idx
WHERE q.idx = %(qa_log_idx)s
"""

LIST_SESSION_QA_LOGS_SQL = """
SELECT idx, session_idx, step, question_type, question_text, answer_text, score, ai_feedback,
       analysis_status, answer_intents, answer_emotions
FROM interview_qa_logs
WHERE session_idx = %(session_idx)s
ORDER BY step
"""

# 같은 이벤트 재시도(ANALYZING), 리포트 워커 인수(PENDING·ANALYZING), DLQ 재처리(FAILED)를 허용.
# COMPLETED·SKIPPED는 인수하지 않는다.
CLAIM_FOR_ANALYSIS_SQL = """
UPDATE interview_qa_logs
SET analysis_status = 'ANALYZING'
WHERE idx = %(qa_log_idx)s AND analysis_status IN ('PENDING', 'ANALYZING', 'FAILED')
"""

SAVE_ANALYSIS_SQL = """
UPDATE interview_qa_logs
SET score = %(score)s, ai_feedback = %(ai_feedback)s, answer_summary = %(answer_summary)s,
    answer_intents = %(answer_intents)s, answer_emotions = %(answer_emotions)s,
    analysis_status = 'COMPLETED'
WHERE idx = %(qa_log_idx)s AND analysis_status = 'ANALYZING'
"""

# session_idx 조건: 이벤트의 sessionId와 다른 세션의 문항은 바꾸지 않는다
MARK_ANALYSIS_FAILED_SQL = """
UPDATE interview_qa_logs
SET analysis_status = 'FAILED'
WHERE idx = %(qa_log_idx)s AND session_idx = %(session_idx)s
  AND analysis_status IN ('PENDING', 'ANALYZING')
"""

# 타임아웃으로 FAILED가 된 세션도 리포트 저장에 성공하면 COMPLETED로 복구한다
COMPLETE_SESSION_SQL = """
UPDATE interview_sessions
SET status = 'COMPLETED', completed_at = NOW()
WHERE idx = %(session_idx)s AND status IN ('ANALYZING', 'FAILED')
"""

FAIL_SESSION_SQL = """
UPDATE interview_sessions
SET status = 'FAILED'
WHERE idx = %(session_idx)s AND status = 'ANALYZING'
"""

GET_REPORT_SQL = """
SELECT idx, total_score FROM interview_reports WHERE session_idx = %(session_idx)s
"""

INSERT_REPORT_SQL = """
INSERT INTO interview_reports
    (session_idx, total_score, category_scores, overall_feedback, strengths, weaknesses)
VALUES (%(session_idx)s, %(total_score)s, %(category_scores)s, %(overall_feedback)s,
        %(strengths)s, %(weaknesses)s)
ON CONFLICT (session_idx) DO NOTHING
RETURNING idx, total_score
"""


def _session(row: Mapping[str, Any]) -> SessionRow:
    return SessionRow(
        idx=int(row["idx"]),
        user_idx=int(row["user_idx"]),
        occupation=row["occupation"],
        experience=row["experience"],
        status=row["status"],
    )


def _qa_log(row: Mapping[str, Any]) -> QaLogRow:
    return QaLogRow(
        idx=int(row["idx"]),
        session_idx=int(row["session_idx"]),
        step=int(row["step"]),
        question_type=row["question_type"],
        question_text=row["question_text"],
        answer_text=row["answer_text"],
        score=row["score"],
        ai_feedback=row["ai_feedback"],
        analysis_status=row["analysis_status"],
        answer_intents=row.get("answer_intents"),
        answer_emotions=row.get("answer_emotions"),
    )


def _qa_log_for_scoring(row: Mapping[str, Any]) -> QaLogForScoring:
    return QaLogForScoring(
        idx=int(row["idx"]),
        session_idx=int(row["session_idx"]),
        step=int(row["step"]),
        question_type=row["question_type"],
        question_text=row["question_text"],
        answer_text=row["answer_text"],
        analysis_status=row["analysis_status"],
        occupation=row["occupation"],
        experience=row["experience"],
        ideal_answer=row["ideal_answer"],
        intent_category=row.get("intent_category"),
    )


def _total_score(row: Mapping[str, Any]) -> Decimal:
    """DB에서 읽은 리포트 total_score. NULL이면(V5 NOT NULL 이전 행) IncompleteReportError."""
    value = row["total_score"]
    if value is None:
        raise IncompleteReportError(f"report {row['idx']} has null total_score")
    return value


def _report(row: Mapping[str, Any]) -> ReportRow:
    return ReportRow(idx=int(row["idx"]), total_score=_total_score(row))


class PgInterviewRepository:
    def __init__(self, pool: AsyncConnectionPool) -> None:
        self._pool = pool

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[AsyncConnection]:
        """블록이 정상 종료하면 커밋, 예외면 롤백. LLM 호출을 이 안에서 하지 않는다."""
        async with self._pool.connection() as conn, conn.transaction():
            yield conn

    # --- 내부 실행 도우미 ---

    async def _fetch_one(self, sql: str, params: Mapping[str, Any]) -> dict[str, Any] | None:
        async with self._pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(sql, params)
            return await cur.fetchone()

    async def _fetch_all(self, sql: str, params: Mapping[str, Any]) -> list[dict[str, Any]]:
        async with self._pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(sql, params)
            return await cur.fetchall()

    async def _update(self, sql: str, params: Mapping[str, Any]) -> int:
        async with self._pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(sql, params)
            return cur.rowcount

    # --- 멱등성 ---

    async def is_processed(self, event_id: UUID, consumer_group: str) -> bool:
        row = await self._fetch_one(
            IS_PROCESSED_SQL, {"event_id": event_id, "consumer_group": consumer_group}
        )
        return row is not None

    async def mark_processed(
        self, conn: AsyncConnection, event_id: UUID, consumer_group: str
    ) -> bool:
        """처음 기록하면 True. 이미 있으면(중복 이벤트) False."""
        async with conn.cursor() as cur:
            await cur.execute(
                MARK_PROCESSED_SQL, {"event_id": event_id, "consumer_group": consumer_group}
            )
            return cur.rowcount == 1

    # --- 세션 ---

    async def get_session(self, session_idx: int) -> SessionRow | None:
        row = await self._fetch_one(GET_SESSION_SQL, {"session_idx": session_idx})
        return _session(row) if row else None

    async def get_session_progress(self, session_idx: int) -> tuple[str, int | None] | None:
        """(세션 상태, 마지막 문항 step). LLM 게이트의 세션 대기 판정용."""
        row = await self._fetch_one(GET_SESSION_PROGRESS_SQL, {"session_idx": session_idx})
        return (row["status"], row["last_step"]) if row else None

    async def complete_session(self, conn: AsyncConnection, session_idx: int) -> bool:
        """ANALYZING·FAILED → COMPLETED (completed_at = NOW()). 이미 COMPLETED면 False."""
        async with conn.cursor() as cur:
            await cur.execute(COMPLETE_SESSION_SQL, {"session_idx": session_idx})
            return cur.rowcount == 1

    async def get_session_in(self, conn: AsyncConnection, session_idx: int) -> SessionRow | None:
        """트랜잭션 안에서 세션 상태를 다시 읽는다."""
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(GET_SESSION_SQL, {"session_idx": session_idx})
            row = await cur.fetchone()
        return _session(row) if row else None

    async def fail_session(self, session_idx: int) -> bool:
        """ANALYZING → FAILED (interview.completed DLQ 적재 시)."""
        return await self._update(FAIL_SESSION_SQL, {"session_idx": session_idx}) == 1

    # --- 문항 ---

    async def get_qa_log_for_scoring(self, qa_log_idx: int) -> QaLogForScoring | None:
        row = await self._fetch_one(GET_QA_LOG_FOR_SCORING_SQL, {"qa_log_idx": qa_log_idx})
        return _qa_log_for_scoring(row) if row else None

    async def list_session_qa_logs(self, session_idx: int) -> list[QaLogRow]:
        rows = await self._fetch_all(LIST_SESSION_QA_LOGS_SQL, {"session_idx": session_idx})
        return [_qa_log(row) for row in rows]

    async def claim_for_analysis(self, qa_log_idx: int) -> bool:
        """PENDING·ANALYZING·FAILED → ANALYZING. COMPLETED·SKIPPED(또는 행 없음)면 False."""
        return await self._update(CLAIM_FOR_ANALYSIS_SQL, {"qa_log_idx": qa_log_idx}) == 1

    async def save_analysis(
        self, conn: AsyncConnection, qa_log_idx: int, values: AnalysisValues
    ) -> bool:
        """ANALYZING일 때만 분석 결과 저장 + COMPLETED. 다른 쪽이 먼저 끝냈으면 False."""
        async with conn.cursor() as cur:
            await cur.execute(
                SAVE_ANALYSIS_SQL,
                {
                    "qa_log_idx": qa_log_idx,
                    "score": values.score,
                    "ai_feedback": values.ai_feedback,
                    "answer_summary": values.answer_summary,
                    "answer_intents": Jsonb(list(values.answer_intents)),
                    "answer_emotions": Jsonb(list(values.answer_emotions)),
                },
            )
            return cur.rowcount == 1

    async def mark_analysis_failed(self, qa_log_idx: int, session_idx: int) -> bool:
        """PENDING·ANALYZING → FAILED. 문항이 session_idx 세션의 것일 때만."""
        params = {"qa_log_idx": qa_log_idx, "session_idx": session_idx}
        return await self._update(MARK_ANALYSIS_FAILED_SQL, params) == 1

    # --- 리포트 ---

    async def get_report(self, session_idx: int) -> ReportRow | None:
        row = await self._fetch_one(GET_REPORT_SQL, {"session_idx": session_idx})
        return _report(row) if row else None

    async def insert_report(self, conn: AsyncConnection, report: NewReport) -> InsertedReport:
        """세션당 1행(session_idx UNIQUE). 이미 있으면 새로 만들지 않고 기존 행을 돌려준다.

        비어 있는 필수 값이 있으면 INSERT하지 않고 IncompleteReportError(호출부 트랜잭션 롤백).
        기존 행의 total_score가 NULL이어도 IncompleteReportError.
        """
        ensure_report_complete(report)
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                INSERT_REPORT_SQL,
                {
                    "session_idx": report.session_idx,
                    "total_score": report.total_score,
                    "category_scores": Jsonb(dict(report.category_scores)),
                    "overall_feedback": report.overall_feedback,
                    "strengths": Jsonb(list(report.strengths)),
                    "weaknesses": Jsonb(list(report.weaknesses)),
                },
            )
            row = await cur.fetchone()
            if row is not None:
                return InsertedReport(
                    idx=int(row["idx"]), total_score=_total_score(row), created=True
                )
            await cur.execute(GET_REPORT_SQL, {"session_idx": report.session_idx})
            existing = await cur.fetchone()
        if existing is None:  # ON CONFLICT 직후 행이 사라진 경우(세션 삭제 CASCADE)
            raise LookupError(f"report for session {report.session_idx} disappeared")
        return InsertedReport(
            idx=int(existing["idx"]), total_score=_total_score(existing), created=False
        )

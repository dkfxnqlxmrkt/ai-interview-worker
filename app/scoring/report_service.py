"""interview.completed 처리: 레이스 가드 → 종합 리포트 저장 + 세션 COMPLETED
(Consumer Group `ai-report-generator`).

흐름 (contracts.md 2장 정합성 정책 3, Consumer별 처리):
1. processed_events에 있으면: 세션 COMPLETED + 리포트 있음 → REPUBLISH(발행만 다시),
   아니면 DUPLICATE
2. 세션 없음(`user.withdrawn`으로 삭제) → 경고 로그 후 SKIPPED, 발행하지 않는다.
   생성 도중에 지워지면 저장이 실패(FK 위반 등)하고 재시도에서 여기로 온다.
   IN_PROGRESS → InvalidEventError(재시도 없이 DLQ)
3. 리포트가 이미 있으면(재발행 이벤트) 생성을 건너뛴다.
   - 세션도 이미 COMPLETED(다른 이벤트가 리포트를 만들고 알렸다): processed 기록 후 SKIPPED,
     발행하지 않는다(중복 알림 억제). 기록이 0행이면(같은 이벤트를 다른 인스턴스가 먼저 커밋)
     REPUBLISH처럼 발행한다.
   - 세션이 ANALYZING·FAILED: 7로(전환·발행만)
4. 레이스 가드: PENDING·ANALYZING 문항을 최대 report_pending_wait_seconds 기다린 뒤,
   남은 PENDING·ANALYZING·FAILED 문항을 직접 채점(claim → LLM → 조건부 저장)
   (직접 채점도 answer.submitted와 같은 변환으로 답변 의도·감정 태그를 저장한다)
5. SKIPPED가 아닌데 COMPLETED가 아닌 문항이 남으면 ReportNotReadyError(재시도) — 리포트에서
   문항이 빠지지 않게 한다. 모두 COMPLETED면 리포트 요청 구성(저장된 태그의 의도·감정 분포
   집계 포함), total_score = 문항 점수 평균
6. LLM 리포트 생성 — 트랜잭션 밖
7. 한 트랜잭션: processed_events INSERT → 리포트 INSERT(있으면 기존 행) → 세션 COMPLETED
8. 발행 정보를 돌려준다. 발행·오프셋 커밋은 Consumer가 DB 커밋 후에 한다.

LLM 호출과 대기는 모두 트랜잭션 밖이라 트랜잭션은 문장 몇 개로 짧다(statement_timeout 안).

DLQ 훅(`on_dead_letter`, 결정은 policy.dead_letter_action):
- ANALYZING → FAILED로 바꿨거나 이미 FAILED → report.generated(FAILED)
- 세션 COMPLETED + 리포트 있음 → report.generated(COMPLETED) — 커밋 후 발행만 실패해 DLQ로
  간 경우 알림이 빠지지 않게 한다. eventId가 (원본 eventId, status)로 결정적이라
  이메일은 알림 서비스의 processed_events가, 화면 알림은 프론트엔드가 SSE id로 중복을 거른다.
- 세션 없음·IN_PROGRESS → 발행하지 않는다

점수 없는 리포트 가드(AIS-67, report.generated 계약: COMPLETED면 reportId·totalScore가 값):
- 저장: `insert_report`가 필수 값(total_score·category_scores 4개·strengths·weaknesses)이 비면
  INSERT하지 않고 IncompleteReportError → 트랜잭션 롤백(processed_events 포함), 세션은 그대로.
  채점된 문항이 0개면 그 전에 compute_total_score가 ReportNotReadyError(리포트를 만들지 않음).
- 조회·발행: `get_report`가 total_score NULL 행(V5 NOT NULL 이전)을 IncompleteReportError로
  바꾸고, `completed_publication`도 None 점수를 거부한다. 그래서 새 처리·재발행 이벤트·
  REPUBLISH 모두 COMPLETED를 만들지 않는다.
- IncompleteReportError는 재시도 대상(기존 정책)이라 3회 재시도 뒤 DLQ. 조회 경로(기존 행)는
  재시도해도 결과가 같지만 재시도 정책을 바꾸지 않으려고 그대로 둔다(최대 7s 지연, 결과는 같다).
  정상 흐름과 V5 이후 DB에서는 생기지 않는 조합이다. 훅은 ANALYZING·FAILED
  세션이면 FAILED로 두고 report.generated(FAILED)를 발행하고, COMPLETED 세션이면 발행할 리포트가
  없는 COMPLETED와 같이 발행하지 않는다.
"""

import asyncio
import contextlib
import logging
import time
from uuid import UUID

from app.consumers.events import (
    InterviewCompletedPayload,
    ReportGeneratedPayload,
    ReportStatus,
)
from app.core.deadline import bind_reservation
from app.db.interview_repository import (
    IncompleteReportError,
    NewReport,
    PgInterviewRepository,
    QaLogRow,
    ReportRow,
    SessionRow,
)
from app.llm.base import LLMAdapter
from app.llm.ollama import DEFAULT_EVALUATION_TIMEOUT_SECONDS, DEFAULT_REPORT_TIMEOUT_SECONDS
from app.llm.priority import SessionGate
from app.rag.base import KnowledgeRepository
from app.scoring.answer_service import find_scoring_knowledge, tag_counts, to_analysis_values
from app.scoring.policy import (
    AnalysisStatus,
    DeadLetterAction,
    ReportNotReadyError,
    SessionStateConflictError,
    SessionStatus,
    already_reported,
    build_evaluation_request,
    build_report_request,
    compute_total_score,
    dead_letter_action,
    direct_scoring_targets,
    needs_republish,
    score_as_float,
    scored_items,
    unscored_active_items,
    validate_report_session,
)
from app.scoring.race_guard import Clock, Sleep, wait_for_pending
from app.scoring.results import Outcome, ReportProcessingResult

logger = logging.getLogger(__name__)

DEFAULT_REPORT_CONSUMER_GROUP = "ai-report-generator"
# 취소된 직접 채점의 정리 상한. 리밸런스 취소 대기(10s, consumers/runner.py)보다 짧아야 한다
CANCEL_CLEANUP_SECONDS = 2.0


def completed_publication(
    user_id: int, session_id: int, report: ReportRow
) -> ReportGeneratedPayload:
    """COMPLETED 발행 정보. 점수가 없는 리포트면 IncompleteReportError(발행하지 않는다)."""
    if report.total_score is None:
        raise IncompleteReportError(f"report {report.idx} has null total_score")
    return ReportGeneratedPayload(
        session_id=session_id,
        user_id=user_id,
        report_id=report.idx,
        total_score=score_as_float(report.total_score),
        status=ReportStatus.COMPLETED,
    )


def failed_publication(user_id: int, session_id: int) -> ReportGeneratedPayload:
    return ReportGeneratedPayload(
        session_id=session_id,
        user_id=user_id,
        report_id=None,
        total_score=None,
        status=ReportStatus.FAILED,
    )


class ReportService:
    def __init__(
        self,
        repository: PgInterviewRepository,
        knowledge: KnowledgeRepository,
        llm: LLMAdapter,
        *,
        consumer_group: str = DEFAULT_REPORT_CONSUMER_GROUP,
        pending_wait_seconds: float = 60.0,
        pending_poll_seconds: float = 2.0,
        clock: Clock = time.monotonic,
        sleep: Sleep = asyncio.sleep,
        session_gate: SessionGate | None = None,
        evaluation_timeout_seconds: float = DEFAULT_EVALUATION_TIMEOUT_SECONDS,
        report_timeout_seconds: float = DEFAULT_REPORT_TIMEOUT_SECONDS,
    ) -> None:
        """`evaluation_timeout_seconds`·`report_timeout_seconds`는 LLM 선점 예약 시간 계산용
        (`LLM_EVALUATION_TIMEOUT_SECONDS`·`LLM_REPORT_TIMEOUT_SECONDS`, app/core/deadline.py)."""
        self._evaluation_timeout = evaluation_timeout_seconds
        self._report_timeout = report_timeout_seconds
        self._repo = repository
        self._knowledge = knowledge
        self._llm = llm
        self._session_gate = session_gate
        self._group = consumer_group
        self._wait_seconds = pending_wait_seconds
        self._poll_seconds = pending_poll_seconds
        self._clock = clock
        self._sleep = sleep

    async def process(
        self, event_id: UUID, payload: InterviewCompletedPayload
    ) -> ReportProcessingResult:
        session_id = payload.session_id
        log_extra = {"sessionId": session_id, "eventId": str(event_id)}

        # 0. 면접 종료 → 다음 질문이 더 없으므로 그 세션의 답변 채점 세션 대기를 바로 푼다
        if self._session_gate is not None:
            self._session_gate.note_session_finished(session_id)

        # 1. 멱등성
        if await self._repo.is_processed(event_id, self._group):
            return await self._already_processed(payload, log_extra)

        # 2. 세션
        session = await self._repo.get_session(session_id)
        if session is None:
            async with self._repo.transaction() as conn:
                await self._repo.mark_processed(conn, event_id, self._group)
            logger.warning("interview.completed session deleted, skipped", extra=log_extra)
            return ReportProcessingResult(Outcome.SKIPPED, session_id)
        validate_report_session(session.status)

        # 3. 재발행 이벤트: 리포트가 있으면 생성 생략
        new_report: NewReport | None = None
        existing = await self._repo.get_report(session_id)
        if existing is not None and already_reported(session.status, has_report=True):
            return await self._skip_already_reported(event_id, payload, existing, log_extra)
        if existing is None:
            new_report = await self._build_report(session, payload, log_extra)
        else:
            logger.info("report already exists, completing only", extra=log_extra)

        # 7. 저장 + 상태 전환
        report = await self._save(event_id, session_id, new_report, existing, log_extra)

        # 8. 발행 정보
        publication = completed_publication(payload.user_id, session_id, report)
        logger.info(
            "report saved",
            extra={**log_extra, "reportId": report.idx, "totalScore": publication.total_score},
        )
        return ReportProcessingResult(Outcome.PROCESSED, session_id, publication)

    async def _already_processed(
        self, payload: InterviewCompletedPayload, log_extra: dict
    ) -> ReportProcessingResult:
        session = await self._repo.get_session(payload.session_id)
        # 리포트는 COMPLETED 세션일 때만 읽는다. 그 밖의 상태는 리포트와 관계없이 DUPLICATE라
        # 점수 없는 리포트 가드(IncompleteReportError)가 중복 처리를 막지 않게 한다
        report = None
        if session is not None and session.status == SessionStatus.COMPLETED:
            report = await self._repo.get_report(payload.session_id)
        if session is not None and report is not None and needs_republish(session.status, True):
            logger.info("report.generated republish", extra=log_extra)
            publication = completed_publication(payload.user_id, payload.session_id, report)
            return ReportProcessingResult(Outcome.REPUBLISH, payload.session_id, publication)
        logger.info("interview.completed duplicate, skipped", extra=log_extra)
        return ReportProcessingResult(Outcome.DUPLICATE, payload.session_id)

    async def _skip_already_reported(
        self,
        event_id: UUID,
        payload: InterviewCompletedPayload,
        report: ReportRow,
        log_extra: dict,
    ) -> ReportProcessingResult:
        """처음 받은 이벤트인데 세션이 이미 COMPLETED이고 리포트가 있다.
        processed만 기록하고 발행하지 않는다."""
        async with self._repo.transaction() as conn:
            first = await self._repo.mark_processed(conn, event_id, self._group)
        if first:
            logger.info(
                "report already generated and notified, skipped",
                extra={**log_extra, "reportId": report.idx},
            )
            return ReportProcessingResult(Outcome.SKIPPED, payload.session_id)
        # 같은 이벤트를 다른 인스턴스가 먼저 커밋했다. 그쪽이 발행 전에 멈췄을 수 있으므로
        # processed가 있는 재전달(REPUBLISH)과 같이 발행한다.
        logger.info("report.generated republish (processed concurrently)", extra=log_extra)
        publication = completed_publication(payload.user_id, payload.session_id, report)
        return ReportProcessingResult(Outcome.REPUBLISH, payload.session_id, publication)

    async def _build_report(
        self, session: SessionRow, payload: InterviewCompletedPayload, log_extra: dict
    ) -> NewReport:
        # 4. 레이스 가드
        items = await wait_for_pending(
            lambda: self._repo.list_session_qa_logs(session.idx),
            wait_seconds=self._wait_seconds,
            poll_seconds=self._poll_seconds,
            clock=self._clock,
            sleep=self._sleep,
        )
        targets = direct_scoring_targets(items)
        if targets:
            logger.info(
                "scoring remaining answers directly",
                extra={**log_extra, "qaLogIds": [item.idx for item in targets]},
            )
            for index, item in enumerate(targets):
                # 이 채점 뒤에 남은 문항 채점 + 리포트 시간을 예약해 선점이 예산을 넘기지 않게 한다
                remaining = len(targets) - index - 1
                reserved = remaining * self._evaluation_timeout + self._report_timeout
                with bind_reservation(reserved, calls=remaining + 1):  # 남은 채점 + 리포트
                    try:
                        await self._score_directly(item, log_extra)
                    except asyncio.CancelledError:
                        await self._return_cancelled_item(item)
                        raise
            items = await self._repo.list_session_qa_logs(session.idx)

        # 5. 리포트 입력 — 채점 안 된 문항이 남으면 만들지 않고 재시도한다
        missing = unscored_active_items(items)
        if missing:
            logger.warning(
                "some answers are not scored yet, report postponed",
                extra={**log_extra, "qaLogIds": [item.idx for item in missing]},
            )
            raise ReportNotReadyError(f"session {session.idx}: {len(missing)} answers not scored")
        scored = scored_items(items)
        if len(scored) != payload.total_questions:
            logger.info(
                "scored count differs from totalQuestions",
                extra={
                    **log_extra,
                    "scoredCount": len(scored),
                    "totalQuestions": payload.total_questions,
                },
            )
        request = build_report_request(session.occupation, session.experience, scored)
        total_score = compute_total_score([item.score for item in scored])

        # 6. LLM — 트랜잭션 밖
        logger.info(
            "report generation started", extra={**log_extra, "itemCount": len(request.items)}
        )
        with bind_reservation(0.0, calls=0):  # 마지막 LLM 호출. 뒤에 예약할 작업이 없다
            result = await self._llm.generate_report(request)
        return NewReport(
            session_idx=session.idx,
            total_score=total_score,
            category_scores=result.category_scores.model_dump(),
            overall_feedback=result.overall_feedback,
            strengths=list(result.strengths),
            weaknesses=list(result.weaknesses),
        )

    async def _return_cancelled_item(self, item: QaLogRow) -> None:
        """직접 채점이 리밸런스·종료로 취소됐다. 다른 Pod가 이 이벤트를 다시 받는다(AIS-64).

        ANALYZING으로 남기면 거기서 레이스 가드가 최대 60s를 기다리므로 FAILED로 돌려놓는다.
        인수할 때 이미 ANALYZING이던 문항은 answer Consumer가 채점 중일 수 있어 두고 간다.
        """
        if item.analysis_status == AnalysisStatus.ANALYZING:
            return
        with contextlib.suppress(Exception):
            async with asyncio.timeout(CANCEL_CLEANUP_SECONDS):
                await self._repo.mark_analysis_failed(item.idx, item.session_idx)

    async def _score_directly(self, item: QaLogRow, log_extra: dict) -> None:
        """리포트 워커의 문항 직접 채점. answer.submitted 이벤트 id를 모르므로
        processed_events는 쓰지 않는다. 이중 채점은 claim(ANALYZING 전환)·조건부 저장으로 막는다.

        저장이 0행이면 상태를 다시 읽어 COMPLETED가 아니면 ReportNotReadyError — 인수 중
        answer DLQ 훅이 FAILED로 바꾼 경우 등. 재시도에서 FAILED 문항을 다시 직접 채점한다.
        """
        if not await self._repo.claim_for_analysis(item.idx):
            return  # 조회 후 다른 쪽이 COMPLETED로 끝냈다(아니면 5단계 확인에서 걸린다)
        row = await self._repo.get_qa_log_for_scoring(item.idx)
        if row is None:  # 세션 삭제(회원 탈퇴)
            return
        try:
            knowledge = await find_scoring_knowledge(self._knowledge, row.knowledge_idx)
            request = build_evaluation_request(row, knowledge)
            evaluation = await self._llm.evaluate_answer(request)
            values = to_analysis_values(evaluation, request)
            async with self._repo.transaction() as conn:
                saved = await self._repo.save_analysis(conn, item.idx, values)
        except Exception as exc:
            # LLM·DB 어느 쪽이든 실패하면 claim한 문항을 FAILED로 돌려놓는다.
            # ANALYZING으로 남기면 재시도 때 레이스 가드가 아무도 처리하지 않는 이 문항을
            # 다시 기다려(최대 60s) 처리 예산을 소모한다. FAILED면 재시도에서 바로 직접 채점한다.
            # mark_analysis_failed는 PENDING·ANALYZING만 바꾸므로
            # 실제로 저장된 행은 건드리지 않는다.
            # 취소(CancelledError)는 Exception이 아니라 호출부(_build_report)가 처리한다.
            try:
                await self._repo.mark_analysis_failed(item.idx, item.session_idx)
            except Exception:
                logger.warning(
                    "failed to mark analysis failed after direct scoring error",
                    extra={**log_extra, "qaLogId": item.idx, "errorType": type(exc).__name__},
                )
            raise
        if saved:
            logger.info(
                "answer scored by report worker",
                extra={**log_extra, "qaLogId": item.idx, **tag_counts(values)},
            )
            return
        current = await self._repo.get_qa_log_for_scoring(item.idx)
        status = current.analysis_status if current is not None else None
        if status == AnalysisStatus.COMPLETED:
            logger.info("answer saved by another worker", extra={**log_extra, "qaLogId": item.idx})
            return
        logger.warning(
            "answer analysis not saved by report worker",
            extra={**log_extra, "qaLogId": item.idx, "analysisStatus": status},
        )
        raise ReportNotReadyError(f"qaLog {item.idx} is {status} after direct scoring")

    async def _save(
        self,
        event_id: UUID,
        session_id: int,
        new_report: NewReport | None,
        existing: ReportRow | None,
        log_extra: dict,
    ) -> ReportRow:
        async with self._repo.transaction() as conn:
            first = await self._repo.mark_processed(conn, event_id, self._group)
            if not first:
                # 같은 이벤트를 다른 인스턴스가 먼저 커밋했다. 아래는 모두 멱등적이라
                # (리포트는 기존 행, 세션은 이미 COMPLETED) 그대로 진행해 발행 정보를 만든다.
                logger.info("interview.completed processed concurrently", extra=log_extra)
            if new_report is not None:
                inserted = await self._repo.insert_report(conn, new_report)
                report = ReportRow(idx=inserted.idx, total_score=inserted.total_score)
            else:
                assert existing is not None
                report = existing
            if not await self._repo.complete_session(conn, session_id):
                current = await self._repo.get_session_in(conn, session_id)
                if current is None or current.status != SessionStatus.COMPLETED:
                    # 롤백하고 재시도한다 (예: 세션 삭제, 예상 밖 상태)
                    raise SessionStateConflictError(
                        f"session {session_id} cannot be completed from "
                        f"{current.status if current else 'missing'}"
                    )
        return report

    async def on_dead_letter(
        self, payload: InterviewCompletedPayload
    ) -> ReportGeneratedPayload | None:
        """DLQ 적재 시 호출. 발행할 report.generated 정보(없으면 None)를 돌려준다.

        세션 ANALYZING → FAILED를 먼저 시도하고, 바뀌지 않았으면 현재 상태로 정한다
        (policy.dead_letter_action). 멱등적이라 훅 재시도에 안전하다.
        """
        session_id = payload.session_id
        log_extra = {"sessionId": session_id}
        failed_now = await self._repo.fail_session(session_id)
        session = None if failed_now else await self._repo.get_session(session_id)
        report = None
        if session is not None and session.status == SessionStatus.COMPLETED:
            try:
                report = await self._repo.get_report(session_id)
            except IncompleteReportError:
                # 점수 없는 리포트는 발행할 리포트가 아니다 — 리포트 없는 COMPLETED와 같이 처리
                logger.warning("report has null score, not published", extra=log_extra)
        action = dead_letter_action(
            session.status if session is not None else None,
            failed_now=failed_now,
            has_report=report is not None,
        )
        logger.info(
            "interview.completed dead letter handled",
            extra={
                **log_extra,
                "action": action.value,
                "sessionStatus": "FAILED" if failed_now else (session.status if session else None),
            },
        )
        match action:
            case DeadLetterAction.PUBLISH_FAILED:
                return failed_publication(payload.user_id, session_id)
            case DeadLetterAction.PUBLISH_COMPLETED:
                assert report is not None
                return completed_publication(payload.user_id, session_id, report)
            case DeadLetterAction.RETRY:
                raise SessionStateConflictError(
                    f"session {session_id} is still ANALYZING after fail attempt"
                )
            case _:
                return None

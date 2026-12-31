"""answer.submitted 처리: 문항 채점·피드백 저장 (Consumer Group `ai-answer-analyzer`).

흐름 (contracts.md 2장 Consumer별 처리):
1. processed_events에 있으면 DUPLICATE
2. 문항 조회. 세션까지 없으면(`user.withdrawn`으로 삭제) 경고 로그 후 SKIPPED.
   세션은 있는데 문항이 없거나 세션이 이벤트와 다르면 InvalidEventError(재시도 없이 DLQ)
3. COMPLETED·SKIPPED 문항은 채점하지 않는다(멱등성만 기록).
   채점할 문항이면 근거 지식(모범 답안·역량)을 Worker DB에서 읽는다(`find_scoring_knowledge`)
4. claim(PENDING·ANALYZING·FAILED → ANALYZING). 실패하면 SKIPPED
5. LLM 채점 — 트랜잭션 밖. LLMError는 그대로 던진다(Consumer가 재시도·DLQ 판단)
   세션 게이트가 있으면 먼저 그 세션의 다음 질문 응답(또는 면접 종료, 상한 30s)을 기다린 뒤
   고정 delay 없이 채점한다. 꼬리질문이 채점보다 먼저 Ollama를 쓰게 하려는 것.
   (app/llm/priority.py) 판정은 문항 순번: 응답이 끝난 `nextStep` > 이벤트 `step`이면 해제.
   채점 결과에는 답변 의도·감정 태그(답변 문장 번호 + 분류)가 함께 온다(LLM 호출은 1회).
   번호를 원문 문장으로 바꿔 저장한다(`to_analysis_values`). 태그가 모두 걸러져도 채점은 성공이다.
6. 한 트랜잭션: processed_events INSERT(0행이면 롤백·DUPLICATE) → 분석 결과 저장 → 커밋

저장 컬럼: interview_qa_logs `score`, `ai_feedback`, `answer_summary`, `answer_intents`,
`answer_emotions`, `analysis_status`. 태그 text는 답변 조각이라 로그에는 개수만 남긴다.

재시도 소진·처리 예산 초과로 DLQ에 적재되면 Consumer가 `on_dead_letter`를 호출해 문항을
FAILED로 둔다(이벤트의 sessionId 세션 문항일 때만). 리포트 워커가 FAILED 문항을 직접 채점하므로
리포트는 복구된다. 계약 위반(InvalidEventError)으로 적재된 경우엔 이벤트 내용을 믿을 수 없어
Consumer가 훅을 부르지 않는다.
"""

import logging
from uuid import UUID

from app.consumers.events import AnswerSubmittedPayload, InvalidEventError
from app.db.interview_repository import AnalysisValues, PgInterviewRepository
from app.llm.base import AnswerEvaluation, AnswerEvaluationRequest, LLMAdapter
from app.llm.priority import SessionGate
from app.rag.base import KnowledgeItem, KnowledgeRepository
from app.scoring.policy import (
    build_evaluation_request,
    map_emotion_tags,
    map_intent_tags,
    should_score_answer,
    to_score_decimal,
)
from app.scoring.results import AnswerScoringResult, Outcome

logger = logging.getLogger(__name__)

DEFAULT_ANSWER_CONSUMER_GROUP = "ai-answer-analyzer"


def to_analysis_values(
    evaluation: AnswerEvaluation, request: AnswerEvaluationRequest
) -> AnalysisValues:
    """채점 결과 → 저장 값. 태그 번호는 LLM에 넘긴 request.answer_sentences로 매핑한다.

    answer.submitted, 리포트 워커 직접 채점, scoring.requested 경로가 같이 쓴다.
    """
    return AnalysisValues(
        score=to_score_decimal(evaluation.score),
        ai_feedback=evaluation.feedback,
        answer_summary=evaluation.summary,
        answer_intents=map_intent_tags(evaluation.intents, request.answer_sentences),
        answer_emotions=map_emotion_tags(evaluation.emotions, request.answer_sentences),
    )


async def find_scoring_knowledge(
    knowledge: KnowledgeRepository, knowledge_idx: int | None
) -> KnowledgeItem | None:
    """문항의 근거 지식. 번호가 NULL이거나 행이 없으면 None.

    DB 오류는 삼키지 않는다(모범 답안 없이 채점하지 않고 재시도로 보낸다).
    """
    if knowledge_idx is None:
        return None
    return await knowledge.find_by_idx(knowledge_idx)


def tag_counts(values: AnalysisValues) -> dict[str, int]:
    """로그용 태그 개수 (text는 남기지 않는다)."""
    return {
        "intentCount": len(values.answer_intents),
        "emotionCount": len(values.answer_emotions),
    }


class AnswerScoringService:
    def __init__(
        self,
        repository: PgInterviewRepository,
        knowledge: KnowledgeRepository,
        llm: LLMAdapter,
        consumer_group: str = DEFAULT_ANSWER_CONSUMER_GROUP,
        *,
        session_gate: SessionGate | None = None,
    ) -> None:
        self._repo = repository
        self._knowledge = knowledge
        self._llm = llm
        self._group = consumer_group
        self._session_gate = session_gate

    async def process(self, event_id: UUID, payload: AnswerSubmittedPayload) -> AnswerScoringResult:
        qa_log_id = payload.qa_log_id
        log_extra = {
            "sessionId": payload.session_id,
            "qaLogId": qa_log_id,
            "eventId": str(event_id),
        }

        if await self._repo.is_processed(event_id, self._group):
            logger.info("answer.submitted duplicate, skipped", extra=log_extra)
            return AnswerScoringResult(Outcome.DUPLICATE, qa_log_id)

        row = await self._repo.get_qa_log_for_scoring(qa_log_id)
        if row is None:
            if await self._repo.get_session(payload.session_id) is None:
                # DLQ로 보내면 탈퇴한 회원의 답변 원문이 DLQ 토픽에 남는다
                logger.warning("answer.submitted session deleted, skipped", extra=log_extra)
                return await self._skip(event_id, qa_log_id, "SESSION_DELETED", log_extra)
            raise InvalidEventError(f"qaLogId {qa_log_id} 문항이 없다")
        if row.session_idx != payload.session_id:
            raise InvalidEventError(f"qaLogId {qa_log_id}의 세션이 이벤트의 sessionId와 다르다")

        if not should_score_answer(row.analysis_status):
            return await self._skip(event_id, qa_log_id, row.analysis_status, log_extra)

        # claim 전에 읽는다. Worker DB 오류로 실패해도 문항이 ANALYZING으로 남지 않는다
        knowledge = await find_scoring_knowledge(self._knowledge, row.knowledge_idx)

        if not await self._repo.claim_for_analysis(qa_log_id):
            # 조회와 claim 사이에 다른 쪽(리포트 워커)이 끝냈다
            return await self._skip(event_id, qa_log_id, "CLAIM_FAILED", log_extra)

        request = build_evaluation_request(row, knowledge)
        logger.info(
            "answer evaluation started",
            extra={**log_extra, "answerLength": len(request.answer_text)},
        )
        evaluation = await self._evaluate(payload.session_id, payload.step, request)
        values = to_analysis_values(evaluation, request)

        async with self._repo.transaction() as conn:
            if not await self._repo.mark_processed(conn, event_id, self._group):
                # 같은 이벤트를 다른 인스턴스가 먼저 끝냈다. 아무것도 쓰지 않는다.
                logger.info("answer.submitted duplicate at commit, skipped", extra=log_extra)
                return AnswerScoringResult(Outcome.DUPLICATE, qa_log_id)
            saved = await self._repo.save_analysis(conn, qa_log_id, values)

        if not saved:
            # ANALYZING이 아니게 됐다(리포트 워커가 먼저 저장·DLQ 훅이 FAILED 처리).
            # 이 이벤트는 처리한 것으로 기록하고, 문항은 그 쪽 결과를 따른다.
            logger.info("answer analysis not saved: status changed", extra=log_extra)
            return AnswerScoringResult(Outcome.SKIPPED, qa_log_id)

        logger.info(
            "answer analysis saved",
            extra={**log_extra, "score": float(values.score), **tag_counts(values)},
        )
        return AnswerScoringResult(Outcome.PROCESSED, qa_log_id, values.score)

    async def _evaluate(
        self, session_id: int, answered_step: int, request: AnswerEvaluationRequest
    ) -> AnswerEvaluation:
        """LLM 채점. LLMError는 그대로 Consumer로 던진다."""
        gate = self._session_gate
        if gate is None:
            return await self._llm.evaluate_answer(request)
        # 실행 자리를 얻기 전에 그 세션의 다음 질문 응답을 기다린 뒤, 고정 delay 없이 채점한다
        await gate.wait_for_next_question(session_id, answered_step)
        return await gate.evaluate_answer_after_session_wait(request)

    async def _skip(
        self, event_id: UUID, qa_log_id: int, reason: str, log_extra: dict
    ) -> AnswerScoringResult:
        async with self._repo.transaction() as conn:
            first = await self._repo.mark_processed(conn, event_id, self._group)
        logger.info("answer.submitted skipped", extra={**log_extra, "reason": reason})
        return AnswerScoringResult(Outcome.SKIPPED if first else Outcome.DUPLICATE, qa_log_id)

    async def on_dead_letter(self, payload: AnswerSubmittedPayload) -> bool:
        """DLQ 적재 시 호출. 이벤트 세션의 PENDING·ANALYZING 문항을 FAILED로. 바꿨으면 True."""
        changed = await self._repo.mark_analysis_failed(payload.qa_log_id, payload.session_id)
        logger.info(
            "answer analysis marked failed" if changed else "answer analysis not marked failed",
            extra={"sessionId": payload.session_id, "qaLogId": payload.qa_log_id},
        )
        return changed

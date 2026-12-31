"""`POST /ai/v1/questions/first`, `/next` (contracts.md 1장).

요청마다 INFO 로그 1줄(questionType, knowledgeId, fallback, elapsedMs, next는 sessionId).
질문·답변·모범 답안 요약 원문은 로그에 넣지 않는다.

`/next`는 처리가 끝나면(성공·실패 모두) 세션 게이트에 `note_question_served(sessionId, nextStep)`를
기록한다.
그 세션의 answer.submitted 채점이 이것을 기다렸다가 시작한다. (app/llm/priority.py)

서비스 처리 전체를 `request_deadline_seconds`(< 15초) 데드라인으로 감싼다. 넘기면 진행 중인
DB·LLM 호출을 취소하고 503 `DEADLINE_EXCEEDED`로 응답한다. (app/api/errors.py)
"""

import asyncio
import logging
import time
from collections.abc import Awaitable
from typing import Annotated, Any

from fastapi import APIRouter, Depends

from app.api.deps import get_question_service, get_session_gate
from app.api.errors import RequestDeadlineExceededError
from app.api.schemas import FirstQuestionRequest, NextQuestionRequest, QuestionResponse
from app.core.config import get_settings
from app.llm.priority import SessionGate
from app.questions.service import QuestionResult, QuestionService

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/questions", tags=["questions"])


def get_request_deadline_seconds() -> float:
    """요청 데드라인(초). 테스트는 `app.dependency_overrides`로 짧게 바꾼다."""
    return get_settings().request_deadline_seconds


ServiceDep = Annotated[QuestionService, Depends(get_question_service)]
DeadlineDep = Annotated[float, Depends(get_request_deadline_seconds)]
SessionGateDep = Annotated[SessionGate | None, Depends(get_session_gate)]


def _elapsed_ms(started: float) -> int:
    return round((time.perf_counter() - started) * 1000)


def _to_response(result: QuestionResult) -> QuestionResponse:
    return QuestionResponse(
        question_type=result.question_type,
        question_text=result.question_text,
        knowledge_id=result.knowledge_id,
        ideal_answer_summary=result.ideal_answer_summary,
    )


def _log_result(message: str, result: QuestionResult, started: float, **extra: Any) -> None:
    logger.info(
        message,
        extra={
            **extra,
            "questionType": result.question_type.value,
            "knowledgeId": result.knowledge_id,
            "fallback": result.fallback,
            "elapsedMs": _elapsed_ms(started),
            # 대체 시에만: LLM 실패 시점에 미리 시작한 후보 조회가 끝나 있었는지·그 뒤 기다린 시간
            **(
                {
                    "fallbackPrefetchReady": result.fallback_prefetch_ready,
                    "fallbackWaitMs": result.fallback_wait_ms,
                }
                if result.fallback
                else {}
            ),
        },
    )


async def _within_deadline(
    call: Awaitable[QuestionResult], deadline_seconds: float, started: float
) -> QuestionResult:
    """데드라인 안에 끝나지 않으면 `call`을 취소하고 `RequestDeadlineExceededError`를 던진다.

    데드라인이 만료되지 않았는데 하위 계층이 던진 `TimeoutError`는 그대로 전파한다(500).
    """
    timeout = asyncio.timeout(deadline_seconds)
    try:
        async with timeout:
            return await call
    except TimeoutError:
        if not timeout.expired():
            raise
        raise RequestDeadlineExceededError(deadline_seconds, _elapsed_ms(started)) from None


@router.post("/first", response_model=QuestionResponse, response_model_by_alias=True)
async def first_question(
    body: FirstQuestionRequest, service: ServiceDep, deadline_seconds: DeadlineDep
) -> QuestionResponse:
    started = time.perf_counter()
    result = await _within_deadline(
        service.first_question(body.occupation, body.experience, body.previous_questions),
        deadline_seconds,
        started,
    )
    _log_result("first question selected", result, started)
    return _to_response(result)


@router.post("/next", response_model=QuestionResponse, response_model_by_alias=True)
async def next_question(
    body: NextQuestionRequest,
    service: ServiceDep,
    deadline_seconds: DeadlineDep,
    session_gate: SessionGateDep,
) -> QuestionResponse:
    started = time.perf_counter()
    try:
        result = await _within_deadline(
            service.next_question(
                occupation=body.occupation,
                experience=body.experience,
                next_step=body.next_step,
                max_questions=body.max_questions,
                qa_history=[item.to_turn() for item in body.qa_history],
                previous_questions=body.previous_questions,
            ),
            deadline_seconds,
            started,
        )
    finally:
        # 성공·대체·실패 모두. 이 세션의 답변 채점이 다음 질문 응답을 기다리고 있다
        if session_gate is not None:
            session_gate.note_question_served(body.session_id, body.next_step)
    _log_result("next question selected", result, started, sessionId=body.session_id)
    return _to_response(result)

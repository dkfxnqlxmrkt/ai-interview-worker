"""scoring.requested·report.requested 계산 (3-3 문서 7장, AIS-106).

- 요청에 담긴 값만 쓴다. 면접 DB와 processed_events를 읽지도 쓰지도 않는다. 같은 요청이 두 번 오면
  다시 계산하고, 중복 결과는 Core API가 거른다. 모범 답안만 `knowledgeId`로 Worker DB에서 읽는다.
- 프롬프트·점수 반올림·태그 변환은 옛 처리(answer_service.py, report_service.py)와 같은 함수를 쓴다.
- 채점은 다음 질문이 저장된 뒤에 요청되므로 세션 대기를 하지 않는다. 옛 채점이 세션 대기를 마친
  뒤와 같은 상태라 고정 delay 없이 시작한다. 동시 1건·꼬리질문 우선·선점·예산 보호는 그대로다.
"""

from app.consumers.events import ReportRequestedPayload, ScoringRequestedPayload
from app.db.interview_repository import AnalysisValues
from app.llm.base import LLMAdapter, ReportItem, ReportResult
from app.llm.priority import SessionGate
from app.rag.base import KnowledgeRepository
from app.scoring.answer_service import find_scoring_knowledge, to_analysis_values
from app.scoring.policy import build_evaluation_request, to_report_request


class RequestService:
    def __init__(
        self,
        knowledge: KnowledgeRepository,
        llm: LLMAdapter,
        *,
        session_gate: SessionGate | None = None,
    ) -> None:
        self._knowledge = knowledge
        self._llm = llm
        self._session_gate = session_gate

    async def score(self, payload: ScoringRequestedPayload) -> AnalysisValues:
        knowledge = await find_scoring_knowledge(self._knowledge, payload.knowledge_id)
        request = build_evaluation_request(payload, knowledge)
        if self._session_gate is None:
            evaluation = await self._llm.evaluate_answer(request)
        else:
            evaluation = await self._session_gate.evaluate_answer_after_session_wait(request)
        return to_analysis_values(evaluation, request)

    async def report(self, payload: ReportRequestedPayload) -> ReportResult:
        request = to_report_request(
            payload.occupation,
            payload.experience,
            [ReportItem(**item.model_dump()) for item in payload.items],
            payload.intent_counts,
            payload.emotion_counts,
        )
        return await self._llm.generate_report(request)

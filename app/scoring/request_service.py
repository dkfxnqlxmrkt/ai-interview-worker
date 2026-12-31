"""scoring.requested·report.requested 계산 (3-3 문서 7장).

- 요청에 담긴 값만 쓴다. 상태를 저장하지 않으므로 같은 요청이 두 번 오면 다시 계산하고, 중복 결과는
  Core API가 거른다. 모범 답안만 `knowledgeId`로 Worker DB에서 읽는다.
- LLMError는 그대로 던진다(재시도·DLQ 판단은 `MessageProcessor`).
"""

from app.consumers.events import ReportRequestedPayload, ScoringRequestedPayload
from app.llm.base import LLMAdapter, ReportResult
from app.rag.base import KnowledgeRepository
from app.scoring.policy import (
    AnalysisValues,
    build_evaluation_request,
    build_report_request,
    to_analysis_values,
)


class RequestService:
    def __init__(self, knowledge: KnowledgeRepository, llm: LLMAdapter) -> None:
        self._knowledge = knowledge
        self._llm = llm

    async def score(self, payload: ScoringRequestedPayload) -> AnalysisValues:
        # 번호가 없거나 행이 없으면 모범 답안 없이 채점한다. DB 오류는 삼키지 않고 재시도로 보낸다
        knowledge = None
        if payload.knowledge_id is not None:
            knowledge = await self._knowledge.find_by_idx(payload.knowledge_id)
        request = build_evaluation_request(payload, knowledge)
        return to_analysis_values(await self._llm.evaluate_answer(request), request)

    async def report(self, payload: ReportRequestedPayload) -> ReportResult:
        return await self._llm.generate_report(build_report_request(payload))

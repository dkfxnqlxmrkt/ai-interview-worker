"""결정적인 가짜 LLM Adapter. 로컬 실행(`llm_provider=fake`)과 단위 테스트용."""

from collections import deque

from app.llm.base import (
    AnswerEvaluation,
    AnswerEvaluationRequest,
    FollowUpQuestion,
    FollowUpRequest,
    LLMError,
)

_MAIN_QUESTION_PREVIEW = 40


class FakeLLMAdapter:
    """입력만으로 결과가 정해지는 어댑터.

    - 꼬리질문: 본질문 앞부분을 넣은 고정 문장.
    - 채점: 무응답은 0점, 그 외에는 답변 길이에 비례한 점수(최대 90).
    - `fail_next(exc)`로 다음 호출(들)에서 지정한 예외를 던지게 할 수 있다.
    """

    def __init__(self) -> None:
        self._pending_errors: deque[LLMError] = deque()
        self.follow_up_requests: list[FollowUpRequest] = []
        self.evaluation_requests: list[AnswerEvaluationRequest] = []
        self.closed = False

    def fail_next(self, *errors: LLMError) -> None:
        """다음 호출부터 순서대로 하나씩 예외를 던진다. (호출 종류 무관)"""
        self._pending_errors.extend(errors)

    def _raise_pending(self) -> None:
        if self._pending_errors:
            raise self._pending_errors.popleft()

    async def generate_follow_up(self, request: FollowUpRequest) -> FollowUpQuestion:
        self.follow_up_requests.append(request)
        self._raise_pending()
        topic = request.main_question.strip()[:_MAIN_QUESTION_PREVIEW]
        return FollowUpQuestion(
            question_text=(
                f"방금 답변하신 '{topic}' 질문과 관련해"
                " 구체적인 사례를 하나 들어 설명해 주시겠습니까?"
            )
        )

    async def evaluate_answer(self, request: AnswerEvaluationRequest) -> AnswerEvaluation:
        self.evaluation_requests.append(request)
        self._raise_pending()
        answer = request.answer_text.strip()
        if not answer:
            return AnswerEvaluation(
                score=0,
                feedback=(
                    "답변이 없어 평가할 수 없습니다. 질문 의도에 맞춰 경험을 들어 답해 보세요."
                ),
                summary="답변하지 않음",
            )
        score = min(90, 30 + len(answer) // 10)
        return AnswerEvaluation(
            score=score,
            feedback="질문에 맞춰 답변했습니다. 구체적인 사례와 결과를 덧붙이면 더 좋습니다.",
            summary=f"{len(answer)}자 분량의 답변",
        )

    async def aclose(self) -> None:
        self.closed = True

"""결정적인 가짜 LLM Adapter. 로컬 실행(`llm_provider=fake`)과 단위 테스트용."""

from collections import deque

from app.llm.base import (
    AnswerEvaluation,
    AnswerEvaluationRequest,
    CategoryScores,
    EmotionCategory,
    EmotionTag,
    FollowUpQuestion,
    FollowUpRequest,
    IntentCategory,
    IntentTag,
    LLMError,
    ReportRequest,
    ReportResult,
)

_MAIN_QUESTION_PREVIEW = 40


class FakeLLMAdapter:
    """입력만으로 결과가 정해지는 어댑터.

    - 꼬리질문: 본질문 앞부분을 넣은 고정 문장.
    - 채점: 무응답은 0점, 그 외에는 답변 길이에 비례한 점수(최대 90).
      태그는 답변 문장 목록이 있으면 1번 문장을 intent background·emotion neutral로 하나씩,
      없으면(무응답) [].
    - 종합 리포트: 범주 점수는 문항 점수 평균(소수 첫째 자리 반올림)에 범주별 고정 오프셋
      (expertise 0, logic -5, communication +5, attitude +10)을 더해 0~100으로 자른 값.
      강점은 최고점 문항, 약점은 최저점 문항의 step으로 만든다.
    - `fail_next(exc)`로 다음 호출(들)에서 지정한 예외를 던지게 할 수 있다.
    """

    def __init__(self) -> None:
        self._pending_errors: deque[LLMError] = deque()
        self.follow_up_requests: list[FollowUpRequest] = []
        self.evaluation_requests: list[AnswerEvaluationRequest] = []
        self.report_requests: list[ReportRequest] = []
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
        has_sentences = bool(request.answer_sentences)
        return AnswerEvaluation(
            score=score,
            feedback="질문에 맞춰 답변했습니다. 구체적인 사례와 결과를 덧붙이면 더 좋습니다.",
            summary=f"{len(answer)}자 분량의 답변",
            intents=(
                [IntentTag(sentence=1, category=IntentCategory.BACKGROUND)] if has_sentences else []
            ),
            emotions=(
                [EmotionTag(sentence=1, category=EmotionCategory.NEUTRAL)] if has_sentences else []
            ),
        )

    async def generate_report(self, request: ReportRequest) -> ReportResult:
        self.report_requests.append(request)
        self._raise_pending()
        items = request.items
        average = round(sum(item.score for item in items) / len(items), 1)
        best = max(items, key=lambda item: (item.score, -item.step))
        worst = min(items, key=lambda item: (item.score, item.step))
        return ReportResult(
            category_scores=CategoryScores(
                expertise=_clamp_score(average),
                logic=_clamp_score(average - 5),
                communication=_clamp_score(average + 5),
                attitude=_clamp_score(average + 10),
            ),
            overall_feedback=(
                f"총 {len(items)}개 문항에 답변했고 문항 평균 점수는 {average:g}점입니다."
                " 경험을 구체적인 사례와 결과로 설명하면 더 좋은 평가를 받을 수 있습니다."
                " 답변의 핵심을 먼저 말하는 연습을 권합니다."
            ),
            strengths=[f"{best.step}번 문항에서 질문 의도에 맞게 답변했습니다."],
            weaknesses=[f"{worst.step}번 문항의 답변을 더 구체적으로 보완하면 좋습니다."],
        )

    async def aclose(self) -> None:
        self.closed = True


def _clamp_score(value: float) -> float:
    return min(100.0, max(0.0, value))

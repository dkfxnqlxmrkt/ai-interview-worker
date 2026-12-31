"""채점·리포트의 판단 로직. I/O가 없어 단위 테스트로 바로 검증한다.

- 점수 반올림(소수 둘째 자리)
- 답변 태그(의도·감정): 답변 문장 분리, LLM 문장 번호 → 원문 문장 형식 변환
- LLM 요청 구성(질문·답변은 요청 본문의 값, 답변은 길이 제한)과 채점 결과 변환
"""

import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

from app.consumers.events import ReportRequestedPayload, ScoringRequestedPayload
from app.llm.base import (
    AnswerEvaluation,
    AnswerEvaluationRequest,
    EmotionCategory,
    IntentCategory,
    ReportItem,
    ReportRequest,
)
from app.questions.policy import truncate_answer
from app.rag.base import KnowledgeItem

SCORE_QUANTUM = Decimal("0.01")


# --- 점수 --------------------------------------------------------------------


def to_score_decimal(value: float | Decimal) -> Decimal:
    """0~100 점수를 소수 둘째 자리로 (ROUND_HALF_UP)."""
    decimal = value if isinstance(value, Decimal) else Decimal(str(value))
    if not decimal.is_finite() or not Decimal(0) <= decimal <= Decimal(100):
        raise ValueError(f"score out of range: {value}")
    return decimal.quantize(SCORE_QUANTUM, rounding=ROUND_HALF_UP)


# --- 답변 태그 -----------------------------------------------------------------

# 결과에 넣는 태그 수 상한 (종류별)
MAX_TAGS_PER_KIND = 10
# 채점 프롬프트에 번호를 붙여 넣는 답변 문장 수 상한. 넘는 문장은 태그 대상이 아니다
MAX_SENTENCES = 20

_WHITESPACE = re.compile(r"\s+")
# 줄바꿈, 또는 문장부호(. ? !) 뒤 공백에서 나눈다
_SENTENCE_BREAK = re.compile(r"\n+|(?<=[.?!])\s+")


def split_answer_sentences(answer_text: str) -> list[str]:
    """답변을 태그 대상 문장 목록으로 나눈다.

    줄바꿈 또는 `.`·`?`·`!` 뒤 공백에서 나누고, 각 문장의 연속 공백을 하나로 합쳐 strip한다.
    빈 문장은 버리고 앞에서 MAX_SENTENCES개만 둔다. 구두점이 없으면 전체가 한 문장이다.
    무응답(공백뿐)이면 빈 목록.
    """
    sentences = []
    for part in _SENTENCE_BREAK.split(answer_text):
        sentence = _WHITESPACE.sub(" ", part).strip()
        if sentence:
            sentences.append(sentence)
            if len(sentences) >= MAX_SENTENCES:
                break
    return sentences


def map_answer_tags(
    tags: Iterable[Any], sentences: Sequence[str], allowed: Iterable[str]
) -> list[dict[str, str]]:
    """LLM 태그(문장 번호 + category)를 결과 형식 `[{"text", "expression": "", "category"}]`로.

    tags 항목은 `sentence`·`category` 속성을 가진 객체(IntentTag·EmotionTag)다.
    text는 sentences[번호 - 1] 원문 문장이다. 버리는 항목: 번호가 정수가 아니거나 1~문장 수
    범위 밖, category가 allowed 밖, (번호, category)가 앞 항목과 같음.
    남은 항목 중 앞에서 MAX_TAGS_PER_KIND개만 둔다. 문장이 없으면(무응답) 빈 목록.
    """
    if not sentences:
        return []
    allowed_values = {str(value) for value in allowed}
    kept: list[dict[str, str]] = []
    seen: set[tuple[int, str]] = set()
    for tag in tags:
        number = getattr(tag, "sentence", None)
        category = getattr(tag, "category", None)
        if isinstance(number, bool) or not isinstance(number, int) or category is None:
            continue
        category = str(category)
        if not 1 <= number <= len(sentences) or category not in allowed_values:
            continue
        if (number, category) in seen:
            continue
        seen.add((number, category))
        kept.append({"text": sentences[number - 1], "expression": "", "category": category})
        if len(kept) >= MAX_TAGS_PER_KIND:
            break
    return kept


def map_intent_tags(tags: Iterable[Any], sentences: Sequence[str]) -> list[dict[str, str]]:
    return map_answer_tags(tags, sentences, IntentCategory)


def map_emotion_tags(tags: Iterable[Any], sentences: Sequence[str]) -> list[dict[str, str]]:
    return map_answer_tags(tags, sentences, EmotionCategory)


def parse_intent_category(value: str | None) -> IntentCategory | None:
    """interview_knowledge.intent_category → IntentCategory. NULL·허용 밖 값이면 None."""
    if not value:
        return None
    try:
        return IntentCategory(value.strip().lower())
    except ValueError:
        return None


# --- LLM 요청 구성 -----------------------------------------------------------


def build_evaluation_request(
    payload: ScoringRequestedPayload, knowledge: KnowledgeItem | None
) -> AnswerEvaluationRequest:
    """채점 요청. 답변은 길이 제한, 빈 답변은 무응답.
    근거 지식(`knowledge`)이 없으면 모범 답안·역량 힌트 없이 채점한다.

    태그용 문장 목록은 잘린 답변(LLM이 보는 답변)으로 만든다.
    """
    answer = truncate_answer(payload.answer_text)
    return AnswerEvaluationRequest(
        occupation=payload.occupation,
        experience=payload.experience,
        question_text=payload.question_text,
        answer_text=answer,
        ideal_answer=knowledge.ideal_answer if knowledge else None,
        intent_category=parse_intent_category(knowledge.intent_category if knowledge else None),
        answer_sentences=split_answer_sentences(answer),
    )


def build_report_request(payload: ReportRequestedPayload) -> ReportRequest:
    """리포트 요청. 답변은 길이를 제한하고, 빈 태그 분포는 뺀다."""
    return ReportRequest(
        occupation=payload.occupation,
        experience=payload.experience,
        items=[
            ReportItem(**{**item.model_dump(), "answer_text": truncate_answer(item.answer_text)})
            for item in payload.items
        ],
        # 태그가 하나도 없으면 빈 dict — 프롬프트에서 분포 절을 뺀다
        intent_counts=payload.intent_counts if any(payload.intent_counts.values()) else {},
        emotion_counts=payload.emotion_counts if any(payload.emotion_counts.values()) else {},
    )


# --- 채점 결과 변환 -----------------------------------------------------------


@dataclass(frozen=True)
class AnalysisValues:
    """scoring.finished로 돌려줄 채점 값."""

    score: Decimal
    ai_feedback: str
    answer_summary: str
    # [{"text", "expression": "", "category"}] 형식. 태그가 없으면 빈 목록
    answer_intents: list[dict[str, str]]
    answer_emotions: list[dict[str, str]]


def to_analysis_values(
    evaluation: AnswerEvaluation, request: AnswerEvaluationRequest
) -> AnalysisValues:
    """채점 결과 → 돌려줄 값. 태그 번호는 LLM에 넘긴 request.answer_sentences로 매핑한다."""
    return AnalysisValues(
        score=to_score_decimal(evaluation.score),
        ai_feedback=evaluation.feedback,
        answer_summary=evaluation.summary,
        answer_intents=map_intent_tags(evaluation.intents, request.answer_sentences),
        answer_emotions=map_emotion_tags(evaluation.emotions, request.answer_sentences),
    )


def tag_counts(values: AnalysisValues) -> dict[str, int]:
    """로그용 태그 개수 (text는 남기지 않는다)."""
    return {
        "intentCount": len(values.answer_intents),
        "emotionCount": len(values.answer_emotions),
    }

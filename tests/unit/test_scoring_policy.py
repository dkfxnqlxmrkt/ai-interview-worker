"""app/scoring/policy.py 순수 로직 단위 테스트 (DB·Kafka·LLM 없음). 태그는 test_answer_tags.py."""

from decimal import Decimal

import pytest

from app.consumers.events import ReportRequestedPayload, ScoringRequestedPayload
from app.llm.base import EmotionCategory, IntentCategory, IntentTag
from app.questions.policy import ANSWER_MAX_CHARS
from app.scoring.policy import (
    build_evaluation_request,
    build_report_request,
    map_intent_tags,
    split_answer_sentences,
    to_score_decimal,
)
from tests.contracts import example
from tests.fakes import make_item

# --- 점수 ---


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (85.555, "85.56"),
        (85.554, "85.55"),
        (0, "0.00"),
        (100, "100.00"),
        (Decimal("12.345"), "12.35"),
    ],
)
def test_to_score_decimal_rounds_half_up(value, expected):
    assert to_score_decimal(value) == Decimal(expected)


@pytest.mark.parametrize("value", [-0.01, 100.01, float("nan")])
def test_to_score_decimal_rejects_out_of_range(value):
    with pytest.raises(ValueError):
        to_score_decimal(value)


# --- LLM 요청 구성 ---


def scoring_payload(answer: str) -> ScoringRequestedPayload:
    return ScoringRequestedPayload(
        session_id=1,
        qa_log_id=10,
        occupation="ICT",
        experience="NEW",
        question_text="DB 질문",
        answer_text=answer,
        knowledge_id=None,
    )


def test_build_evaluation_request_truncates_and_handles_no_answer():
    long = build_evaluation_request(scoring_payload("가" * (ANSWER_MAX_CHARS + 50)), None)
    assert len(long.answer_text) == ANSWER_MAX_CHARS
    assert long.question_text == "DB 질문"
    assert long.ideal_answer is None
    assert build_evaluation_request(scoring_payload("답"), make_item(3)).ideal_answer == (
        "모범 답안 3"
    )

    assert build_evaluation_request(scoring_payload(""), None).answer_text == ""


def test_build_report_request_truncates_answers_and_keeps_items():
    payload = example("events", "report.requested")["payload"]
    payload["items"][0]["answerText"] = "가" * (ANSWER_MAX_CHARS + 50)
    payload["items"][0]["score"] = 80.5
    request = build_report_request(ReportRequestedPayload.model_validate(payload))
    first, second = request.items
    assert (first.step, first.question_type, first.score) == (1, "MAIN", 80.5)
    assert len(first.answer_text) == ANSWER_MAX_CHARS
    assert first.feedback == payload["items"][0]["feedback"]
    assert (second.step, second.question_type, second.answer_text) == (2, "FOLLOW_UP", "")


@pytest.mark.parametrize("empty", [{}, {"technology": 0}], ids=["none", "zeros"])
def test_build_report_request_drops_empty_tag_counts(empty):
    """집계가 비었거나 0뿐이면 분포를 프롬프트에 넣지 않는다."""
    payload = example("events", "report.requested")["payload"]
    payload |= {"intentCounts": empty, "emotionCounts": {"neutral": 2}}
    request = build_report_request(ReportRequestedPayload.model_validate(payload))
    assert request.intent_counts == {}
    assert request.emotion_counts[EmotionCategory.NEUTRAL] == 2


# --- 답변 태그 (AIS-46) ---


def test_split_and_map_intent_tags_by_sentence_number():
    sentences = split_answer_sentences(
        "저는  팀 프로젝트에서\n갈등을 조율했습니다. 결과가 좋았습니다."
    )
    assert sentences == ["저는 팀 프로젝트에서", "갈등을 조율했습니다.", "결과가 좋았습니다."]
    tags = [
        IntentTag(sentence=2, category=IntentCategory.PERSONALITY),
        IntentTag(sentence=2, category=IntentCategory.PERSONALITY),  # 중복
        IntentTag(sentence=4, category=IntentCategory.TECHNOLOGY),  # 범위 밖
    ]
    assert map_intent_tags(tags, sentences) == [
        {"text": "갈등을 조율했습니다.", "expression": "", "category": "personality"}
    ]
    assert map_intent_tags(tags, split_answer_sentences("   ")) == []

"""LLM JSON 파싱 (4-3 문서: LLM JSON 파싱 실패 시 예외 처리 검증)."""

import json

import pytest

from app.llm.base import AnswerEvaluation, FollowUpQuestion, LLMResponseParseError
from app.llm.parsing import parse_llm_json


def test_parses_plain_json_with_surrounding_whitespace():
    result = parse_llm_json(
        '  \n{"question_text": "그 결정을 내린 근거는 무엇이었나요?"}\n ', FollowUpQuestion
    )
    assert result.question_text == "그 결정을 내린 근거는 무엇이었나요?"


@pytest.mark.parametrize(
    "text",
    [
        '```json\n{"score": 75, "feedback": "좋습니다.", "summary": "요약"}\n```',
        '```\n{"score": 75, "feedback": "좋습니다.", "summary": "요약"}\n```',
        '  ```json {"score": 75, "feedback": "좋습니다.", "summary": "요약"} ```  ',
    ],
)
def test_parses_code_fenced_json(text):
    result = parse_llm_json(text, AnswerEvaluation)
    assert result.score == 75
    assert result.summary == "요약"


@pytest.mark.parametrize(
    "text",
    [
        "",
        "   ",
        "꼬리질문: 그 프로젝트에서 맡은 역할은?",
        '{"question_text": "끝나지 않은 JSON',
        '["배열은 안 된다"]',
    ],
)
def test_invalid_json_raises_parse_error(text):
    with pytest.raises(LLMResponseParseError):
        parse_llm_json(text, FollowUpQuestion)


@pytest.mark.parametrize("score", [-1, 100.5, 150])
def test_score_out_of_range_raises_parse_error(score):
    text = f'{{"score": {score}, "feedback": "피드백", "summary": "요약"}}'
    with pytest.raises(LLMResponseParseError) as exc_info:
        parse_llm_json(text, AnswerEvaluation)
    assert "score" in str(exc_info.value)


@pytest.mark.parametrize(
    "text",
    [
        '{"feedback": "피드백", "summary": "요약"}',  # 필드 누락
        '{"score": "높음", "feedback": "피드백", "summary": "요약"}',  # 타입 오류
        '{"score": 50, "feedback": "", "summary": "요약"}',  # 빈 문자열
    ],
)
def test_schema_violation_raises_parse_error(text):
    with pytest.raises(LLMResponseParseError):
        parse_llm_json(text, AnswerEvaluation)


def test_follow_up_longer_than_300_chars_raises_parse_error():
    text = '{"question_text": "' + "가" * 301 + '"}'
    with pytest.raises(LLMResponseParseError):
        parse_llm_json(text, FollowUpQuestion)


def test_error_message_does_not_contain_full_raw_text():
    secret_tail = "지원자의개인정보" * 50
    raw = "JSON 아님 " + secret_tail
    with pytest.raises(LLMResponseParseError) as exc_info:
        parse_llm_json(raw, FollowUpQuestion)
    message = str(exc_info.value)
    assert f"length={len(raw)}" in message
    assert secret_tail not in message
    assert exc_info.value.__cause__ is None


@pytest.mark.parametrize(
    ("raw", "model"),
    [
        ("홍길동010-1234-5678 JSON 아님", FollowUpQuestion),  # JSON 문법 오류
        ('["홍길동010-1234-5678"]', FollowUpQuestion),  # 객체가 아님
        ('{"question_text": "홍길동0"}', FollowUpQuestion),  # 스키마 위반(5자 미만)
        ('{"score": "홍길동010-1234-5678", "feedback": "f", "summary": "s"}', AnswerEvaluation),
    ],
)
def test_error_message_has_no_raw_text_head(raw, model):
    """원문 앞부분도 넣지 않는다. 길이·오류 유형·위치만 남긴다."""
    with pytest.raises(LLMResponseParseError) as exc_info:
        parse_llm_json(raw, model)
    message = str(exc_info.value)
    assert "홍길동" not in message
    assert "010-1234" not in message
    assert "head=" not in message
    assert f"length={len(raw)}" in message
    assert model.__name__ in message


def test_json_syntax_error_message_has_error_type_and_position():
    raw = '{"question_text": "닫히지 않은'
    with pytest.raises(LLMResponseParseError) as exc_info:
        parse_llm_json(raw, FollowUpQuestion)
    message = str(exc_info.value)
    assert "pos=" in message and "error=" in message
    assert "닫히지" not in message


@pytest.mark.parametrize("blank", ["     ", " \t\n ", "\u3000\u3000\u3000\u3000\u3000\u3000"])
def test_blank_follow_up_question_raises_parse_error(blank):
    """공백뿐인 꼬리질문은 strip 후 5자 미만이라 검증 실패(→ 서비스가 MAIN으로 대체)."""
    text = json.dumps({"question_text": blank})
    with pytest.raises(LLMResponseParseError) as exc_info:
        parse_llm_json(text, FollowUpQuestion)
    assert "question_text" in str(exc_info.value)


def test_follow_up_question_is_stripped():
    text = json.dumps({"question_text": "  \n 그 결정을 내린 근거는 무엇이었나요? \t "})
    result = parse_llm_json(text, FollowUpQuestion)
    assert result.question_text == "그 결정을 내린 근거는 무엇이었나요?"


def test_validation_error_message_does_not_echo_input_value():
    leaked = "답변에서 그대로 옮겨온 문장" * 30
    text = f'{{"question_text": "{leaked}"}}'
    with pytest.raises(LLMResponseParseError) as exc_info:
        parse_llm_json(text, FollowUpQuestion)
    assert leaked not in str(exc_info.value)
    assert "question_text" in str(exc_info.value)


@pytest.mark.parametrize("score", [0, 100, 0.0, 99.99])
def test_score_boundaries_are_accepted(score):
    text = f'{{"score": {score}, "feedback": "피드백", "summary": "요약"}}'
    assert parse_llm_json(text, AnswerEvaluation).score == score


def test_evaluation_parse_returns_structured_fields():
    """DoD 1(피드백은 어댑터까지): 채점 JSON이 AnswerEvaluation 구조로 검증·변환된다."""
    text = '{"score": 82, "feedback": "근거가 구체적입니다.", "summary": "인덱스 설계 경험"}'
    result = parse_llm_json(text, AnswerEvaluation)
    assert isinstance(result, AnswerEvaluation)
    assert result.model_dump() == {
        "score": 82,
        "feedback": "근거가 구체적입니다.",
        "summary": "인덱스 설계 경험",
        "intents": [],  # 태그 필드 누락은 실패가 아니라 빈 목록 (AIS-46)
        "emotions": [],
    }

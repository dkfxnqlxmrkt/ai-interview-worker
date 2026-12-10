"""FakeLLMAdapter와 create_llm_adapter."""

import pytest

from app.core.config import Settings
from app.core.enums import Experience, Occupation
from app.llm.base import (
    AnswerEvaluationRequest,
    FollowUpRequest,
    LLMResponseParseError,
    LLMTimeoutError,
)
from app.llm.factory import create_llm_adapter
from app.llm.fake import FakeLLMAdapter
from app.llm.ollama import OllamaAdapter

FOLLOW_UP_REQUEST = FollowUpRequest(
    occupation=Occupation.SM,
    experience=Experience.NEW,
    main_question="고객 불만을 해결한 경험이 있나요?",
    answer="환불 절차를 안내하고 재방문을 이끌었습니다.",
)


def _evaluation(answer: str) -> AnswerEvaluationRequest:
    return AnswerEvaluationRequest(
        occupation=Occupation.SM,
        experience=Experience.NEW,
        question_text="고객 불만을 해결한 경험이 있나요?",
        answer_text=answer,
    )


async def test_fake_follow_up_is_deterministic():
    fake = FakeLLMAdapter()
    first = await fake.generate_follow_up(FOLLOW_UP_REQUEST)
    second = await fake.generate_follow_up(FOLLOW_UP_REQUEST)
    assert first == second
    assert "고객 불만" in first.question_text
    assert len(fake.follow_up_requests) == 2


async def test_fake_evaluation_scores_empty_answer_low():
    fake = FakeLLMAdapter()
    empty = await fake.evaluate_answer(_evaluation(""))
    answered = await fake.evaluate_answer(_evaluation("환불 절차를 안내했습니다."))
    assert empty.score == 0
    assert 0 < answered.score <= 100


async def test_fake_fail_next_raises_in_order_then_recovers():
    fake = FakeLLMAdapter()
    fake.fail_next(LLMTimeoutError("t"), LLMResponseParseError("p"))
    with pytest.raises(LLMTimeoutError):
        await fake.generate_follow_up(FOLLOW_UP_REQUEST)
    with pytest.raises(LLMResponseParseError):
        await fake.evaluate_answer(_evaluation("답변"))
    assert (await fake.generate_follow_up(FOLLOW_UP_REQUEST)).question_text


async def test_factory_selects_adapter_by_provider():
    fake = create_llm_adapter(Settings(llm_provider="fake"))
    assert isinstance(fake, FakeLLMAdapter)

    ollama = create_llm_adapter(
        Settings(llm_provider="ollama", llm_model="test-model", llm_timeout_seconds=3)
    )
    assert isinstance(ollama, OllamaAdapter)
    assert ollama._model == "test-model"
    assert ollama._timeout_seconds == 3
    await ollama.aclose()

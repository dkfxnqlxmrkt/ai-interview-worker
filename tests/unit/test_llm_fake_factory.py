"""FakeLLMAdapter와 create_llm_adapter."""

import asyncio

import pytest

from app.core.config import Settings
from app.core.enums import Experience, Occupation
from app.llm.base import (
    AnswerEvaluationRequest,
    FollowUpRequest,
    LLMResponseParseError,
    LLMTimeoutError,
)
from app.llm.factory import create_llm_adapter, warm_up_llm_adapter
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
    # AIS-46: 문장 목록이 있으면 1번 문장을 background·neutral로 태깅, 없으면 태그 없음
    assert (empty.intents, empty.emotions) == ([], [])
    request = _evaluation("환불 절차를 안내했습니다.").model_copy(
        update={"answer_sentences": ["환불 절차를 안내했습니다."]}
    )
    tagged = await fake.evaluate_answer(request)
    assert [(t.sentence, t.category) for t in tagged.intents] == [(1, "background")]
    assert [(t.sentence, t.category) for t in tagged.emotions] == [(1, "neutral")]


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
        Settings(
            llm_provider="ollama",
            llm_model="test-model",
            llm_timeout_seconds=3,
            llm_evaluation_timeout_seconds=45,
            llm_keep_alive="-1",
        )
    )
    assert isinstance(ollama, OllamaAdapter)
    assert ollama._model == "test-model"
    assert ollama._follow_up_timeout_seconds == 3
    assert ollama._evaluation_timeout_seconds == 45
    assert ollama._keep_alive == "-1"
    await ollama.aclose()


async def test_factory_passes_settings_timeouts_and_keep_alive():
    settings = Settings(llm_provider="ollama")
    ollama = create_llm_adapter(settings)
    assert isinstance(ollama, OllamaAdapter)
    assert ollama._follow_up_timeout_seconds == settings.llm_timeout_seconds
    assert ollama._evaluation_timeout_seconds == settings.llm_evaluation_timeout_seconds
    assert ollama._evaluation_timeout_seconds > ollama._follow_up_timeout_seconds
    assert ollama._keep_alive == settings.llm_keep_alive
    await ollama.aclose()


async def test_warm_up_helper_skips_adapter_without_warm_up():
    fake = FakeLLMAdapter()
    await warm_up_llm_adapter(fake)  # 예외 없이 아무것도 하지 않는다
    assert fake.follow_up_requests == []
    assert fake.evaluation_requests == []


async def test_warm_up_helper_calls_warm_up():
    class WarmableAdapter(FakeLLMAdapter):
        def __init__(self) -> None:
            super().__init__()
            self.warmed = 0

        async def warm_up(self) -> bool:
            self.warmed += 1
            return True

    adapter = WarmableAdapter()
    await warm_up_llm_adapter(adapter)
    assert adapter.warmed == 1


async def test_warm_up_helper_swallows_unexpected_error(caplog):
    class BrokenWarmUp(FakeLLMAdapter):
        async def warm_up(self) -> bool:
            raise RuntimeError("boom")

    with caplog.at_level("WARNING", logger="app.llm.factory"):
        await warm_up_llm_adapter(BrokenWarmUp())
    assert caplog.records[-1].errorType == "RuntimeError"


async def test_warm_up_helper_propagates_cancellation():
    class CancelledWarmUp(FakeLLMAdapter):
        async def warm_up(self) -> bool:
            raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await warm_up_llm_adapter(CancelledWarmUp())

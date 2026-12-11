"""설정 기본값·관계 검증: 꼬리질문 LLM 타임아웃은 요청 데드라인 안에 있어야 한다."""

import pytest
from pydantic import ValidationError

from app.core.config import Settings


def test_default_follow_up_llm_timeout_is_11s_within_request_deadline():
    settings = Settings()
    assert Settings.model_fields["llm_timeout_seconds"].default == 11.0
    assert settings.llm_timeout_seconds < settings.request_deadline_seconds < 15


@pytest.mark.parametrize(
    ("llm_timeout", "deadline"), [(13.0, 13.0), (12.0, 10.0), (12.9, 13.0), (11.6, 13.0)]
)
def test_llm_timeout_without_fallback_margin_is_rejected(llm_timeout: float, deadline: float):
    with pytest.raises(ValidationError, match="request_deadline_seconds"):
        Settings(llm_timeout_seconds=llm_timeout, request_deadline_seconds=deadline)


def test_llm_timeout_with_exact_fallback_margin_is_accepted():
    settings = Settings(llm_timeout_seconds=11.5, request_deadline_seconds=13.0)
    assert settings.request_deadline_seconds - settings.llm_timeout_seconds == 1.5

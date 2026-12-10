"""라우터 의존성. 테스트는 `app.dependency_overrides`로 바꾼다."""

from fastapi import Request

from app.llm.priority import SessionGate
from app.questions.service import QuestionService


def get_question_service(request: Request) -> QuestionService:
    """lifespan이 `app.state.question_service`에 둔 서비스."""
    return request.app.state.question_service


def get_session_gate(request: Request) -> SessionGate | None:
    """lifespan이 `app.state.session_gate`에 둔 게이트(LLM과 같은 인스턴스). 없으면 None."""
    return getattr(request.app.state, "session_gate", None)

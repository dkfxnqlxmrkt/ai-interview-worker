"""라우터 의존성. 테스트는 `app.dependency_overrides`로 바꾼다."""

from fastapi import Request

from app.questions.service import QuestionService


def get_question_service(request: Request) -> QuestionService:
    """lifespan이 `app.state.question_service`에 둔 서비스."""
    return request.app.state.question_service

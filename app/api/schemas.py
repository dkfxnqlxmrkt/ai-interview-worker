"""`/ai/v1/questions` 요청·응답 스키마 (contracts.md 1장).

JSON 필드는 camelCase 그대로다. 내부 속성은 snake_case이고 alias로 매핑한다.
응답은 `by_alias=True`로 직렬화되며 `knowledgeId`는 null이어도 키를 생략하지 않는다.
"""

from pydantic import BaseModel, ConfigDict
from pydantic.alias_generators import to_camel

from app.core.enums import Experience, Occupation, QuestionType
from app.llm.base import QaTurn


class CamelModel(BaseModel):
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)


class FirstQuestionRequest(CamelModel):
    occupation: Occupation
    experience: Experience


class QaHistoryItem(CamelModel):
    step: int
    question_type: QuestionType
    question_text: str
    answer_text: str  # 빈 문자열은 무응답

    def to_turn(self) -> QaTurn:
        return QaTurn(
            step=self.step,
            question_type=self.question_type,
            question_text=self.question_text,
            answer_text=self.answer_text,
        )


class NextQuestionRequest(CamelModel):
    session_id: int
    occupation: Occupation
    experience: Experience
    next_step: int
    max_questions: int
    qa_history: list[QaHistoryItem]


class QuestionResponse(CamelModel):
    question_type: QuestionType
    question_text: str
    knowledge_id: int | None


class ErrorResponse(CamelModel):
    code: str
    message: str
    trace_id: str | None

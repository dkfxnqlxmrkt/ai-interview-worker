"""LLM Adapter 인터페이스와 입출력 스키마. 구현은 app/llm/ 아래 각 모듈.

- 어댑터는 LLM 출력 JSON을 아래 결과 모델로 검증해서 반환한다.
- 실패는 LLMError 하위 예외로만 던진다. (호출부가 대체 동작을 결정)
"""

from typing import Protocol

from pydantic import BaseModel, ConfigDict, Field

from app.core.enums import Experience, Occupation, QuestionType


class LLMError(Exception):
    """LLM 호출 실패의 공통 상위 예외."""


class LLMTimeoutError(LLMError):
    """설정한 타임아웃 안에 응답이 없다."""


class LLMUnavailableError(LLMError):
    """연결 실패, HTTP 오류 응답."""


class LLMResponseParseError(LLMError):
    """응답이 JSON이 아니거나 결과 모델 검증에 실패했다."""


class QaTurn(BaseModel):
    step: int
    question_type: QuestionType
    question_text: str
    answer_text: str  # 빈 문자열은 무응답


class FollowUpRequest(BaseModel):
    occupation: Occupation
    experience: Experience
    main_question: str
    answer: str
    ideal_answer: str | None = None  # 근거 지식의 모범 답안 (없을 수 있음)
    history: list[QaTurn] = Field(default_factory=list)


class FollowUpQuestion(BaseModel):
    # 앞뒤 공백을 제거한 뒤 길이를 검사한다. 공백뿐인 출력은 검증 실패(→ MAIN 대체)가 된다.
    # (Core API는 isBlank 질문을 503으로 처리한다)
    model_config = ConfigDict(str_strip_whitespace=True)

    question_text: str = Field(min_length=5, max_length=300)


class AnswerEvaluationRequest(BaseModel):
    occupation: Occupation
    experience: Experience
    question_text: str
    answer_text: str  # 빈 문자열은 무응답 (채점 대상)
    ideal_answer: str | None = None


class AnswerEvaluation(BaseModel):
    """문항 채점 결과. answer.submitted Consumer가 interview_qa_logs에 저장한다."""

    model_config = ConfigDict(str_strip_whitespace=True)

    score: float = Field(ge=0, le=100)
    feedback: str = Field(min_length=1)
    summary: str = Field(min_length=1)


class ReportItem(BaseModel):
    """종합 리포트 입력의 문항 1개 (채점이 끝난 문항만. SKIPPED 제외)."""

    step: int
    question_type: QuestionType
    question_text: str
    answer_text: str  # 빈 문자열은 무응답
    score: float = Field(ge=0, le=100)
    feedback: str


class ReportRequest(BaseModel):
    occupation: Occupation
    experience: Experience
    items: list[ReportItem] = Field(min_length=1)


class CategoryScores(BaseModel):
    """3-2 문서 2-2 categoryScores. 각 0~100."""

    expertise: float = Field(ge=0, le=100)
    logic: float = Field(ge=0, le=100)
    communication: float = Field(ge=0, le=100)
    attitude: float = Field(ge=0, le=100)


class ReportResult(BaseModel):
    """종합 리포트 LLM 결과. total_score는 LLM이 아니라 문항 점수 평균으로 코드가 계산한다."""

    model_config = ConfigDict(str_strip_whitespace=True)

    category_scores: CategoryScores
    overall_feedback: str = Field(min_length=1)
    strengths: list[str] = Field(min_length=1, max_length=5)
    weaknesses: list[str] = Field(min_length=1, max_length=5)


class LLMAdapter(Protocol):
    async def generate_follow_up(self, request: FollowUpRequest) -> FollowUpQuestion: ...

    async def evaluate_answer(self, request: AnswerEvaluationRequest) -> AnswerEvaluation: ...

    async def generate_report(self, request: ReportRequest) -> ReportResult:
        """종합 리포트(범주 점수·총평·강점·약점). Kafka Consumer가 비동기로 호출한다."""
        ...

    async def aclose(self) -> None:
        """HTTP 클라이언트 등 자원 정리."""
        ...

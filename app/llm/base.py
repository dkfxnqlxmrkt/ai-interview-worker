"""LLM Adapter 인터페이스와 입출력 스키마. 구현은 app/llm/ 아래 각 모듈.

- 어댑터는 LLM 출력 JSON을 아래 결과 모델로 검증해서 반환한다.
- 실패는 LLMError 하위 예외로만 던진다. (호출부가 대체 동작을 결정)
"""

from enum import StrEnum
from typing import Any, Protocol

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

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
    # 상한 300자는 프롬프트 안내값(prompts.FOLLOW_UP_MAX_CHARS, 100자)보다 넉넉한 검증 한도다.
    # 모델이 안내값을 조금 넘겨도 대체(MAIN)되지 않게 하고, 출력 토큰은 num_predict로 제한한다.
    model_config = ConfigDict(str_strip_whitespace=True)

    question_text: str = Field(min_length=5, max_length=300)


class IntentCategory(StrEnum):
    """답변 의도 분류 (AI Hub 라벨링 데이터 answer.intent.category)."""

    # 실무·직무 면접
    TECHNOLOGY = "technology"
    ATTITUDE = "attitude"
    # 인성 면접
    BACKGROUND = "background"
    PERSONALITY = "personality"
    ETC = "etc"


class EmotionCategory(StrEnum):
    """답변 감정 분류 (AI Hub 라벨링 데이터 answer.emotion.category)."""

    POSITIVE = "positive"
    NEGATIVE = "negative"
    NEUTRAL = "neutral"


class AnswerEvaluationRequest(BaseModel):
    occupation: Occupation
    experience: Experience
    question_text: str
    answer_text: str  # 빈 문자열은 무응답 (채점 대상)
    ideal_answer: str | None = None
    # 근거 지식의 intent_category. 없거나 허용 값이 아니면 None(프롬프트에서 뺀다)
    intent_category: IntentCategory | None = None
    # answer_text를 문장으로 나눈 목록 (app/scoring/policy.split_answer_sentences).
    # LLM은 태그할 문장을 1부터 시작하는 번호로 고른다. 비면 태그하지 않는다
    answer_sentences: list[str] = Field(default_factory=list)


# LLM이 돌려준 태그 배열에서 검증에 들어가기 전에 보는 최대 항목 수 (비정상 출력 방어)
RAW_TAG_LIMIT = 30


class _AnswerTag(BaseModel):
    """LLM 출력의 답변 태그. 문장 text를 다시 쓰게 하지 않고 답변 문장 목록의 번호만 고르게 한다
    (소형 모델은 원문을 그대로 복사하지 못하고, text 재출력은 채점 시간을 늘린다)."""

    sentence: int = Field(ge=1)  # answer_sentences의 1부터 시작하는 번호


class IntentTag(_AnswerTag):
    """의도 태그. 저장 시 번호를 원문 문장으로 바꾸고 expression은 빈 문자열로 둔다."""

    category: IntentCategory


class EmotionTag(_AnswerTag):
    """LLM 출력의 감정 태그."""

    category: EmotionCategory


def _keep_valid_tags(value: Any, tag_model: type[_AnswerTag]) -> list[_AnswerTag]:
    """태그 배열에서 검증을 통과한 항목만 남긴다. 배열이 아니면 빈 목록.

    category는 앞뒤 공백·대소문자를 무시한다. sentence는 정수 문자열("2")도 받는다.
    번호 범위(문장 수 이내)는 문장 목록을 아는 scoring 쪽이 본다.
    태그 검증 실패가 채점 전체를 실패시키지 않게 예외를 내지 않는다.
    """
    if not isinstance(value, list):
        return []
    kept: list[_AnswerTag] = []
    for raw in value[:RAW_TAG_LIMIT]:
        if isinstance(raw, BaseModel):  # 코드에서 직접 만든 태그(FakeLLMAdapter 등)
            raw = raw.model_dump()
        if not isinstance(raw, dict):
            continue
        item = dict(raw)
        category = item.get("category")
        if isinstance(category, str):
            item["category"] = category.strip().lower()
        try:
            kept.append(tag_model.model_validate(item))
        except ValidationError:
            continue
    return kept


def _require_tag_fields(schema: dict[str, Any]) -> None:
    """Ollama format 스키마에서는 태그 배열을 필수·1개 이상으로 보여 줘 LLM이 항상 태깅하게 한다.

    빈 배열을 허용하면 qwen2.5:3b가 `[]`만 낸다(E2E 실측, AIS-48). 파싱은 누락·빈 배열을
    허용해 기본값 []로 두고, 무응답(문장 없음)이면 어떤 번호든 범위 검증에서 버려져 []가 된다.
    """
    required = schema.setdefault("required", [])
    for name in ("intents", "emotions"):
        if name not in required:
            required.append(name)
        schema["properties"][name]["minItems"] = 1


class AnswerEvaluation(BaseModel):
    """문항 채점 결과. answer.submitted Consumer가 interview_qa_logs에 저장한다.

    intents·emotions는 형식만 검증한 LLM 태그(문장 번호 + category)다. 번호 → 원문 문장 매핑,
    범위 밖 번호 제거·중복 제거·개수 제한은 문장 목록을 아는 scoring 쪽
    (app/scoring/policy.py)이 저장 직전에 한다.
    """

    model_config = ConfigDict(str_strip_whitespace=True, json_schema_extra=_require_tag_fields)

    score: float = Field(ge=0, le=100)
    feedback: str = Field(min_length=1)
    summary: str = Field(min_length=1)
    intents: list[IntentTag] = Field(default_factory=list)
    emotions: list[EmotionTag] = Field(default_factory=list)

    @field_validator("intents", mode="before")
    @classmethod
    def _valid_intents(cls, value: Any) -> list[_AnswerTag]:
        return _keep_valid_tags(value, IntentTag)

    @field_validator("emotions", mode="before")
    @classmethod
    def _valid_emotions(cls, value: Any) -> list[_AnswerTag]:
        return _keep_valid_tags(value, EmotionTag)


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
    # 문항들에 저장된 답변 태그의 분류별 문장 수 (코드가 집계). 비어 있으면 프롬프트에서 뺀다
    intent_counts: dict[IntentCategory, int] = Field(default_factory=dict)
    emotion_counts: dict[EmotionCategory, int] = Field(default_factory=dict)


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

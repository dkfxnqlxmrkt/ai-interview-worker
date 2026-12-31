"""채점·리포트의 판단 로직. I/O가 없어 단위 테스트로 바로 검증한다.

- 문항·세션 상태별 처리 분기
- 레이스 가드: 기다릴 문항, 리포트 워커가 직접 채점할 문항 선택
- 점수 반올림(DECIMAL(5,2)), total_score(문항 점수 평균) 계산
- 답변 태그(의도·감정): 답변 문장 분리, LLM 문장 번호 → 원문 문장 저장 형식 변환, 리포트용 분포 집계
- LLM 요청 구성 (질문·답변은 DB 값, 답변은 길이 제한)
"""

import re
from collections import Counter
from collections.abc import Iterable, Sequence
from decimal import ROUND_HALF_UP, Decimal
from enum import StrEnum
from typing import Any

from app.consumers.events import InvalidEventError, ScoringRequestedPayload
from app.core.enums import Experience, Occupation, QuestionType
from app.db.interview_repository import IncompleteReportError, QaLogForScoring, QaLogRow
from app.llm.base import (
    AnswerEvaluationRequest,
    EmotionCategory,
    IntentCategory,
    ReportItem,
    ReportRequest,
)
from app.questions.policy import truncate_answer
from app.rag.base import KnowledgeItem

SCORE_QUANTUM = Decimal("0.01")


class AnalysisStatus(StrEnum):
    PENDING = "PENDING"
    ANALYZING = "ANALYZING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"


class SessionStatus(StrEnum):
    IN_PROGRESS = "IN_PROGRESS"
    ANALYZING = "ANALYZING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


# 레이스 가드: answer.submitted Consumer가 아직 처리 중일 수 있어 잠시 기다리는 문항
WAIT_STATUSES = frozenset({AnalysisStatus.PENDING, AnalysisStatus.ANALYZING})
# 대기 후에도 남으면 리포트 워커가 직접 채점하는 문항 (ANALYZING 인수 포함)
DIRECT_SCORING_STATUSES = frozenset(
    {AnalysisStatus.PENDING, AnalysisStatus.ANALYZING, AnalysisStatus.FAILED}
)
# answer.submitted에서 채점하지 않고 건너뛰는 문항
ANSWER_SKIP_STATUSES = frozenset({AnalysisStatus.COMPLETED, AnalysisStatus.SKIPPED})


class ReportNotReadyError(Exception):
    """리포트를 만들 준비가 안 됐다. 재시도 대상(계약 위반 아님).

    - 채점 완료 문항이 하나도 없다
    - 직접 채점 뒤에도 SKIPPED가 아닌데 COMPLETED가 아닌 문항이 남았다
      (예: 리포트 워커가 인수한 문항을 answer DLQ 훅이 FAILED로 바꿨다).
      리포트에 문항이 빠지지 않게 생성하지 않고, 재시도에서 FAILED 문항을 다시 직접 채점한다.
    """


class SessionStateConflictError(Exception):
    """조건부 갱신 실패로 세션이 기대한 상태가 아니다. 재시도 대상 (트랜잭션은 롤백)."""


# --- 상태 분기 ---------------------------------------------------------------


def should_score_answer(analysis_status: str) -> bool:
    """answer.submitted: COMPLETED·SKIPPED가 아니면 채점한다 (PENDING·ANALYZING·FAILED)."""
    return analysis_status not in ANSWER_SKIP_STATUSES


def validate_report_session(session_status: str) -> None:
    """interview.completed를 받을 수 없는 세션 상태면 계약 위반(InvalidEventError).

    Core API는 IN_PROGRESS → ANALYZING 전환 후에만 이벤트를 발행한다.
    """
    if session_status == SessionStatus.IN_PROGRESS:
        raise InvalidEventError("세션이 아직 IN_PROGRESS다")
    if session_status not in {status.value for status in SessionStatus}:
        raise InvalidEventError(f"알 수 없는 세션 상태: {session_status}")


def needs_republish(session_status: str, has_report: bool) -> bool:
    """이미 처리한 이벤트를 다시 받았을 때 report.generated를 다시 발행할지.

    처리 후 발행 전에 실패했으면 오프셋이 커밋되지 않아 같은 이벤트가 다시 온다.
    리포트 저장과 COMPLETED 전환은 같은 트랜잭션이므로 둘 다 확인되면 재발행한다.
    """
    return has_report and session_status == SessionStatus.COMPLETED


def already_reported(session_status: str, has_report: bool) -> bool:
    """처리를 시작할 때 이미 리포트가 있고 세션이 COMPLETED인지.

    처음 처리하는 이벤트(processed_events에 없음)가 이 상태를 만나면 다른 이벤트가 이미
    리포트를 만들고 알렸으므로 report.generated를 다시 발행하지 않는다(중복 알림 억제).
    세션이 FAILED·ANALYZING이면(타임아웃 복구·Core API 재발행) 전환 후 발행한다.
    """
    return has_report and session_status == SessionStatus.COMPLETED


class DeadLetterAction(StrEnum):
    """interview.completed DLQ 적재 뒤 할 일."""

    PUBLISH_COMPLETED = "PUBLISH_COMPLETED"  # 리포트가 있다 — 발행만 실패한 경우의 알림 보충
    PUBLISH_FAILED = "PUBLISH_FAILED"  # ANALYZING → FAILED 전환했거나 이미 FAILED
    NONE = "NONE"  # 알릴 대상이 아니다(세션 없음·IN_PROGRESS·리포트 없는 COMPLETED)
    RETRY = "RETRY"  # 조건부 갱신 실패 후에도 ANALYZING — 다시 시도한다


def dead_letter_action(
    session_status: str | None, *, failed_now: bool, has_report: bool
) -> DeadLetterAction:
    """interview.completed DLQ 훅의 발행 결정.

    failed_now: 이번 호출에서 ANALYZING → FAILED 조건부 갱신이 1행을 바꿨는지.
    session_status: 갱신 뒤 다시 읽은 상태(없으면 None).
    """
    if failed_now:
        return DeadLetterAction.PUBLISH_FAILED
    if session_status is None or session_status == SessionStatus.IN_PROGRESS:
        return DeadLetterAction.NONE
    if session_status == SessionStatus.COMPLETED:
        return DeadLetterAction.PUBLISH_COMPLETED if has_report else DeadLetterAction.NONE
    if session_status == SessionStatus.FAILED:
        return DeadLetterAction.PUBLISH_FAILED
    if session_status == SessionStatus.ANALYZING:
        return DeadLetterAction.RETRY
    return DeadLetterAction.NONE  # 알 수 없는 상태


# --- 레이스 가드 -------------------------------------------------------------


def _active(items: Iterable[QaLogRow]) -> list[QaLogRow]:
    return [item for item in items if item.analysis_status != AnalysisStatus.SKIPPED]


def waiting_items(items: Iterable[QaLogRow]) -> list[QaLogRow]:
    """SKIPPED를 뺀 문항 중 PENDING·ANALYZING."""
    return [item for item in _active(items) if item.analysis_status in WAIT_STATUSES]


def direct_scoring_targets(items: Iterable[QaLogRow]) -> list[QaLogRow]:
    """대기 후 리포트 워커가 직접 채점할 문항 (PENDING·ANALYZING·FAILED), step 순."""
    targets = [item for item in _active(items) if item.analysis_status in DIRECT_SCORING_STATUSES]
    return sorted(targets, key=lambda item: item.step)


def scored_items(items: Iterable[QaLogRow]) -> list[QaLogRow]:
    """리포트 입력: COMPLETED이고 점수가 있는 문항, step 순."""
    done = [
        item
        for item in items
        if item.analysis_status == AnalysisStatus.COMPLETED and item.score is not None
    ]
    return sorted(done, key=lambda item: item.step)


def unscored_active_items(items: Iterable[QaLogRow]) -> list[QaLogRow]:
    """SKIPPED가 아닌데 리포트 입력에 들어가지 못하는 문항. 있으면 리포트를 만들지 않는다."""
    scored = {item.idx for item in scored_items(items)}
    return [item for item in _active(items) if item.idx not in scored]


# --- 점수 --------------------------------------------------------------------


def to_score_decimal(value: float | Decimal) -> Decimal:
    """0~100 점수를 DECIMAL(5,2)로 (소수 둘째 자리 ROUND_HALF_UP)."""
    decimal = value if isinstance(value, Decimal) else Decimal(str(value))
    if not decimal.is_finite() or not Decimal(0) <= decimal <= Decimal(100):
        raise ValueError(f"score out of range: {value}")
    return decimal.quantize(SCORE_QUANTUM, rounding=ROUND_HALF_UP)


def compute_total_score(scores: Sequence[float | Decimal]) -> Decimal:
    """문항 점수 평균, 소수 둘째 자리 ROUND_HALF_UP. 빈 목록이면 ReportNotReadyError."""
    if not scores:
        raise ReportNotReadyError("채점 완료 문항이 없다")
    values = [value if isinstance(value, Decimal) else Decimal(str(value)) for value in scores]
    return to_score_decimal(sum(values, Decimal(0)) / len(values))


# --- 답변 태그 -----------------------------------------------------------------

# 저장하는 태그 수 상한 (종류별)
MAX_TAGS_PER_KIND = 10
# 채점 프롬프트에 번호를 붙여 넣는 답변 문장 수 상한. 넘는 문장은 태그 대상이 아니다
MAX_SENTENCES = 20

_WHITESPACE = re.compile(r"\s+")
# 줄바꿈, 또는 문장부호(. ? !) 뒤 공백에서 나눈다
_SENTENCE_BREAK = re.compile(r"\n+|(?<=[.?!])\s+")


def split_answer_sentences(answer_text: str) -> list[str]:
    """답변을 태그 대상 문장 목록으로 나눈다.

    줄바꿈 또는 `.`·`?`·`!` 뒤 공백에서 나누고, 각 문장의 연속 공백을 하나로 합쳐 strip한다.
    빈 문장은 버리고 앞에서 MAX_SENTENCES개만 둔다. 구두점이 없으면 전체가 한 문장이다.
    무응답(공백뿐)이면 빈 목록.
    """
    sentences = []
    for part in _SENTENCE_BREAK.split(answer_text):
        sentence = _WHITESPACE.sub(" ", part).strip()
        if sentence:
            sentences.append(sentence)
            if len(sentences) >= MAX_SENTENCES:
                break
    return sentences


def map_answer_tags(
    tags: Iterable[Any], sentences: Sequence[str], allowed: Iterable[str]
) -> list[dict[str, str]]:
    """LLM 태그(문장 번호 + category)를 저장 형식 `[{"text", "expression": "", "category"}]`로.

    tags 항목은 `sentence`·`category` 속성을 가진 객체(IntentTag·EmotionTag)다.
    text는 sentences[번호 - 1] 원문 문장이다. 버리는 항목: 번호가 정수가 아니거나 1~문장 수
    범위 밖, category가 allowed 밖, (번호, category)가 앞 항목과 같음.
    남은 항목 중 앞에서 MAX_TAGS_PER_KIND개만 둔다. 문장이 없으면(무응답) 빈 목록.
    """
    if not sentences:
        return []
    allowed_values = {str(value) for value in allowed}
    kept: list[dict[str, str]] = []
    seen: set[tuple[int, str]] = set()
    for tag in tags:
        number = getattr(tag, "sentence", None)
        category = getattr(tag, "category", None)
        if isinstance(number, bool) or not isinstance(number, int) or category is None:
            continue
        category = str(category)
        if not 1 <= number <= len(sentences) or category not in allowed_values:
            continue
        if (number, category) in seen:
            continue
        seen.add((number, category))
        kept.append({"text": sentences[number - 1], "expression": "", "category": category})
        if len(kept) >= MAX_TAGS_PER_KIND:
            break
    return kept


def map_intent_tags(tags: Iterable[Any], sentences: Sequence[str]) -> list[dict[str, str]]:
    return map_answer_tags(tags, sentences, IntentCategory)


def map_emotion_tags(tags: Iterable[Any], sentences: Sequence[str]) -> list[dict[str, str]]:
    return map_answer_tags(tags, sentences, EmotionCategory)


def parse_intent_category(value: str | None) -> IntentCategory | None:
    """interview_knowledge.intent_category → IntentCategory. NULL·허용 밖 값이면 None."""
    if not value:
        return None
    try:
        return IntentCategory(value.strip().lower())
    except ValueError:
        return None


def _count_stored_tags[E: StrEnum](stored: Iterable[Any], categories: type[E]) -> dict[E, int]:
    """저장된 태그 JSONB 값들(문항별 배열, NULL 가능)의 category별 개수. 모든 분류를 0부터 센다.

    배열이 아니거나 항목이 객체가 아니거나 category가 허용 밖이면 세지 않는다.
    """
    counter: Counter[E] = Counter()
    for value in stored:
        if not isinstance(value, list):
            continue
        for item in value:
            if not isinstance(item, dict):
                continue
            category = item.get("category")
            if isinstance(category, str) and category in categories._value2member_map_:
                counter[categories(category)] += 1
    return {category: counter[category] for category in categories}


def count_intents(items: Iterable[QaLogRow]) -> dict[IntentCategory, int]:
    return _count_stored_tags((item.answer_intents for item in items), IntentCategory)


def count_emotions(items: Iterable[QaLogRow]) -> dict[EmotionCategory, int]:
    return _count_stored_tags((item.answer_emotions for item in items), EmotionCategory)


# --- LLM 요청 구성 -----------------------------------------------------------


def build_evaluation_request(
    row: QaLogForScoring | ScoringRequestedPayload, knowledge: KnowledgeItem | None
) -> AnswerEvaluationRequest:
    """채점 요청. 질문·답변은 DB 값(answer.submitted 본문 아님)이나 scoring.requested의 값.
    답변은 길이 제한, NULL 답변은 무응답.
    근거 지식(`knowledge`)이 없으면 모범 답안·역량 힌트 없이 채점한다.

    태그용 문장 목록은 잘린 답변(LLM이 보는 답변)으로 만든다.
    """
    answer = truncate_answer(row.answer_text or "")
    return AnswerEvaluationRequest(
        occupation=Occupation(row.occupation),
        experience=Experience(row.experience),
        question_text=row.question_text,
        answer_text=answer,
        ideal_answer=knowledge.ideal_answer if knowledge else None,
        intent_category=parse_intent_category(knowledge.intent_category if knowledge else None),
        answer_sentences=split_answer_sentences(answer),
    )


def build_report_request(
    occupation: str, experience: str, items: Sequence[QaLogRow]
) -> ReportRequest:
    """리포트 요청. items는 scored_items() 결과여야 한다. 비면 ReportNotReadyError.

    문항들에 저장된 답변 태그를 분류별로 집계해 함께 넣는다(직접 채점한 문항 포함).
    """
    if not items:
        raise ReportNotReadyError("채점 완료 문항이 없다")
    return to_report_request(
        Occupation(occupation),
        Experience(experience),
        [
            ReportItem(
                step=item.step,
                question_type=QuestionType(item.question_type),
                question_text=item.question_text,
                answer_text=item.answer_text or "",
                score=float(item.score),
                feedback=item.ai_feedback or "",
            )
            for item in items
        ],
        count_intents(items),
        count_emotions(items),
    )


def to_report_request(
    occupation: Occupation,
    experience: Experience,
    items: Sequence[ReportItem],
    intent_counts: dict[IntentCategory, int],
    emotion_counts: dict[EmotionCategory, int],
) -> ReportRequest:
    """옛 처리와 report.requested가 같이 쓰는 마지막 단계: 답변 길이 제한, 빈 태그 분포 제거."""
    return ReportRequest(
        occupation=occupation,
        experience=experience,
        items=[
            item.model_copy(update={"answer_text": truncate_answer(item.answer_text)})
            for item in items
        ],
        # 태그가 하나도 없으면 빈 dict — 프롬프트에서 분포 절을 뺀다
        intent_counts=intent_counts if any(intent_counts.values()) else {},
        emotion_counts=emotion_counts if any(emotion_counts.values()) else {},
    )


def score_as_float(value: Decimal) -> float:
    """report.generated의 totalScore (JSON number). None이면 IncompleteReportError."""
    if value is None:
        raise IncompleteReportError("totalScore is null")
    return float(value)

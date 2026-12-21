"""질문 유형 결정·입력 정리 같은 순수 로직. I/O가 없어 단위 테스트로 바로 검증한다.

`/questions/next` 질문 유형은 LLM 호출 전에 이 모듈이 정한다 (contracts.md 1장).
"""

import math
from collections.abc import Sequence

from app.core.enums import QuestionType
from app.llm.base import QaTurn

# LLM·임베딩에 넘기는 답변 최대 길이. 프롬프트 크기와 응답 시간을 묶어 둔다.
ANSWER_MAX_CHARS = 2000


def truncate_answer(text: str, limit: int = ANSWER_MAX_CHARS) -> str:
    return text[:limit]


def is_no_answer(answer_text: str) -> bool:
    """빈 문자열(공백만 있는 경우 포함)은 무응답이다."""
    return not answer_text.strip()


def sort_history(history: Sequence[QaTurn]) -> list[QaTurn]:
    return sorted(history, key=lambda turn: turn.step)


def exclusion_stages(asked: Sequence[str], previous: Sequence[str]) -> list[list[str]]:
    """본질문을 고를 때 차례로 시도할 제외 목록 (contracts.md 1장 "새 질문이 없을 때").

    지난 면접 질문(previous, 최근 순)을 전부 → 최근 절반(홀수면 올림) → 없음으로 풀어 간다.
    같은 면접에서 낸 질문(asked)은 모든 단계에서 제외한다. 앞 단계와 같은 목록은 넣지 않는다.
    """
    keeps = (len(previous), math.ceil(len(previous) / 2), 0)
    stages = [tuple(dict.fromkeys([*asked, *previous[:keep]])) for keep in keeps]
    return [list(stage) for stage in dict.fromkeys(stages)]


def required_main_count(max_questions: int) -> int:
    """본질문 최소 개수. 기본 5문항이면 3개 (contracts.md 1장)."""
    return math.ceil(max_questions / 2)


def decide_question_type(
    history: Sequence[QaTurn],
    next_step: int,
    max_questions: int,
) -> QuestionType:
    """다음 문항 유형을 정한다. history는 step 오름차순이어야 한다.

    FOLLOW_UP은 아래를 모두 만족할 때만 고른다. 하나라도 아니면 MAIN.
    - 마지막 문항이 MAIN (FOLLOW_UP 다음 FOLLOW_UP 금지)
    - 마지막 답변이 무응답이 아님 (무응답에는 새 본질문)
    - 이번에 꼬리질문을 내도 남은 문항으로 본질문 최소 개수를 채울 수 있음
    """
    if not history:
        return QuestionType.MAIN
    last = history[-1]
    if last.question_type != QuestionType.MAIN:
        return QuestionType.MAIN
    if is_no_answer(last.answer_text):
        return QuestionType.MAIN

    remaining = max_questions - next_step + 1  # 이번 문항 포함
    mains = sum(1 for turn in history if turn.question_type == QuestionType.MAIN)
    if mains + (remaining - 1) < required_main_count(max_questions):
        return QuestionType.MAIN
    return QuestionType.FOLLOW_UP

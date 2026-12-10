"""질문 선택 서비스. `/ai/v1/questions/first`·`/next`의 비즈니스 로직.

- 본질문: 지식 베이스 `question_text` 원문 그대로, `knowledge_id = item.idx`.
- 꼬리질문: 직전 본질문의 근거 지식(`find_by_question_text`)을 찾아 LLM으로 생성.
  `knowledge_id`는 그 근거의 idx, 없으면 None.
- LLM 실패(`LLMError`)는 본질문으로 대체한다. 5xx를 내지 않는다.
- 질문·답변 원문은 로그에 남기지 않는다.
"""

import logging
import random
from collections.abc import Sequence
from dataclasses import dataclass

from app.core.enums import Experience, Occupation, QuestionType
from app.llm.base import FollowUpRequest, LLMAdapter, LLMError, QaTurn
from app.questions.policy import (
    decide_question_type,
    is_no_answer,
    sort_history,
    truncate_answer,
)
from app.rag.base import Embedder, KnowledgeItem, KnowledgeRepository

logger = logging.getLogger(__name__)


class KnowledgeNotFoundError(Exception):
    """해당 직군·경력에 출제할 수 있는 지식(질문)이 남아 있지 않다."""

    def __init__(self, occupation: Occupation, experience: Experience) -> None:
        super().__init__(
            f"출제할 질문이 없습니다 (occupation={occupation}, experience={experience})"
        )
        self.occupation = occupation
        self.experience = experience


@dataclass(frozen=True, slots=True)
class QuestionResult:
    question_type: QuestionType
    question_text: str
    knowledge_id: int | None
    fallback: bool = False  # 꼬리질문 생성 실패로 본질문을 대신 냈는지


class QuestionService:
    def __init__(
        self,
        repository: KnowledgeRepository,
        embedder: Embedder,
        llm: LLMAdapter,
        *,
        candidate_limit: int = 10,
        rng: random.Random | None = None,
    ) -> None:
        self._repository = repository
        self._embedder = embedder
        self._llm = llm
        self._candidate_limit = candidate_limit
        self._rng = rng or random.Random()

    async def first_question(
        self, occupation: Occupation, experience: Experience
    ) -> QuestionResult:
        item = await self._repository.pick_random(occupation, experience)
        if item is None:
            raise KnowledgeNotFoundError(occupation, experience)
        return _main_result(item)

    async def next_question(
        self,
        occupation: Occupation,
        experience: Experience,
        next_step: int,
        max_questions: int,
        qa_history: Sequence[QaTurn],
    ) -> QuestionResult:
        history = sort_history(qa_history)
        if not history:
            return await self.first_question(occupation, experience)

        question_type = decide_question_type(history, next_step, max_questions)
        if question_type == QuestionType.MAIN:
            return await self._select_main(occupation, experience, history)

        try:
            return await self._generate_follow_up(occupation, experience, history)
        except LLMError as exc:
            logger.warning(
                "follow-up generation failed, falling back to main question",
                extra={"fallback": True, "errorType": type(exc).__name__},
            )
            result = await self._select_main(occupation, experience, history)
            return QuestionResult(
                question_type=result.question_type,
                question_text=result.question_text,
                knowledge_id=result.knowledge_id,
                fallback=True,
            )

    async def _generate_follow_up(
        self,
        occupation: Occupation,
        experience: Experience,
        history: list[QaTurn],
    ) -> QuestionResult:
        # decide_question_type이 FOLLOW_UP을 고른 경우 마지막 문항은 항상 MAIN이다.
        last_main = history[-1]
        if last_main.question_type != QuestionType.MAIN:  # 방어: 꼬리 연속 금지
            return await self._select_main(occupation, experience, history)

        basis = await self._repository.find_by_question_text(
            last_main.question_text, occupation, experience
        )
        request = FollowUpRequest(
            occupation=occupation,
            experience=experience,
            main_question=last_main.question_text,
            answer=truncate_answer(last_main.answer_text),
            ideal_answer=basis.ideal_answer if basis else None,
            history=[
                turn.model_copy(update={"answer_text": truncate_answer(turn.answer_text)})
                for turn in history
            ],
        )
        follow_up = await self._llm.generate_follow_up(request)
        return QuestionResult(
            question_type=QuestionType.FOLLOW_UP,
            question_text=follow_up.question_text,
            knowledge_id=basis.idx if basis else None,
        )

    async def _select_main(
        self,
        occupation: Occupation,
        experience: Experience,
        history: list[QaTurn],
    ) -> QuestionResult:
        """이미 낸 질문을 빼고 마지막 답변과 가까운 본질문을 고른다."""
        exclude = list(dict.fromkeys(turn.question_text for turn in history))
        last_answer = history[-1].answer_text if history else ""

        item: KnowledgeItem | None = None
        if not is_no_answer(last_answer):
            embedding = await self._embedder.embed(truncate_answer(last_answer))
            candidates = await self._repository.search_similar(
                embedding,
                occupation,
                experience,
                exclude_question_texts=exclude,
                limit=self._candidate_limit,
            )
            if candidates:
                item = self._rng.choice(candidates)
        if item is None:
            item = await self._repository.pick_random(
                occupation, experience, exclude_question_texts=exclude
            )
        if item is None:
            raise KnowledgeNotFoundError(occupation, experience)
        return _main_result(item)


def _main_result(item: KnowledgeItem) -> QuestionResult:
    return QuestionResult(
        question_type=QuestionType.MAIN,
        question_text=item.question_text,
        knowledge_id=item.idx,
    )

"""질문 선택 서비스. `/ai/v1/questions/first`·`/next`의 비즈니스 로직.

- 본질문: 지식 베이스 `question_text` 원문 그대로, `knowledge_id = item.idx`.
- 지난 면접 질문(`previous_questions`)은 본질문을 고르는 모든 경로(첫 질문·본질문·대체)에서 뺀다.
  남은 질문이 없으면 `exclusion_stages` 순서로 푼다. (AIS-83)
- 꼬리질문: 직전 본질문의 근거 지식(`find_by_question_text`)을 찾아 LLM으로 생성.
  `knowledge_id`는 그 근거의 idx, 없으면 None.
- `ideal_answer_summary`는 `knowledge_id`가 가리키는 지식의 `answer_summary` 원문 그대로다.
  근거나 요약이 없으면 None. (AIS-104)
- LLM 실패(`LLMError`)는 본질문으로 대체한다. 5xx를 내지 않는다.
- 대체 본질문 추측 실행(AIS-51): 꼬리질문을 시도할 때 LLM 호출과 동시에 대체용 본질문 후보 조회
  (답변 임베딩 + pgvector, 없으면 무작위)를 Task로 시작한다. Ollama가 CPU를 다 쓰는 동안
  임베딩이 1~2초 이상 느려져, 꼬리질문 타임아웃(11s) 뒤에 대체를 시작하면 요청 데드라인(13s)을
  넘겼다(E2E 실측 13.2s → 503).
  - 미리 하는 것은 I/O(후보 조회, `_fetch_main_candidates`)뿐이다. 무작위 선택(`rng.choice`)은
    대체가 확정된 뒤 `_choose_main`에서 하므로 rng 순서·선택 결과는 기존 대체 경로와 같다.
    `_select_main`도 같은 두 함수를 쓴다.
  - 꼬리질문이 성공하거나 LLMError가 아닌 예외·바깥 취소로 끝나면 Task를 취소하고
    `PREFETCH_CLEANUP_SECONDS`까지 정리를 기다린다(풀 커넥션 반환). 결과·예외는 done 콜백이
    읽어 "exception was never retrieved" 경고를 막는다.
  - 미리 한 조회가 실패하면 대체 시점에 그 예외가 그대로 나온다(기존 대체 실패와 같은 처리).
  - MAIN이 정해진 경로(직전이 FOLLOW_UP, 무응답, 본질문 수 부족 등)는 추측 실행을 하지 않는다.
- 질문·답변·모범 답안 요약 원문은 로그에 남기지 않는다.
"""

import asyncio
import logging
import random
import time
from collections.abc import Sequence
from dataclasses import dataclass, replace

from app.core.enums import Experience, Occupation, QuestionType
from app.llm.base import FollowUpRequest, LLMAdapter, LLMError, QaTurn
from app.questions.policy import (
    decide_question_type,
    exclusion_stages,
    is_no_answer,
    sort_history,
    truncate_answer,
)
from app.rag.base import Embedder, KnowledgeItem, KnowledgeRepository

logger = logging.getLogger(__name__)

# 꼬리질문 성공 등으로 버리는 추측 실행 Task의 취소 정리를 기다리는 최대 시간(초).
# DB 조회 중이면 psycopg가 취소를 보내고 커넥션을 풀에 돌려줄 때까지 기다린다.
# 넘으면 백그라운드로 둔다
# 데드라인 취소 시 이 시간만큼 503이 늦어진다. REQUEST_DEADLINE_SECONDS(13) + 이 값 < Core API 15초.
PREFETCH_CLEANUP_SECONDS = 1.0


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
    ideal_answer_summary: str | None  # 근거 지식의 answer_summary 원문
    fallback: bool = False  # 꼬리질문 생성 실패로 본질문을 대신 냈는지
    # 대체 시 미리 시작한 본질문 후보 조회를 썼는지, 실패 뒤 그 결과를 기다린 시간(ms). 로그용
    # 대체 시: LLM 실패 시점에 미리 시작한 후보 조회가 이미 끝나 있었는지, 그 뒤 기다린 시간
    fallback_prefetch_ready: bool | None = None
    fallback_wait_ms: int | None = None


@dataclass(frozen=True, slots=True)
class _MainCandidates:
    """본질문 후보 조회 결과(I/O만). 선택은 `_choose_main`이 한다."""

    similar: list[KnowledgeItem]  # 유사도 후보. 있으면 이 중에서 무작위로 고른다
    random_item: KnowledgeItem | None  # 유사도 후보가 없을 때 무작위 1건 (없으면 None)


def _retrieve_result(task: asyncio.Task) -> None:
    """버린 Task의 예외를 읽어 "Task exception was never retrieved" 경고를 막는다."""
    if not task.cancelled():
        task.exception()


async def _discard(task: asyncio.Task) -> None:
    """쓰지 않을 추측 실행 Task를 취소하고 정리를 잠시 기다린다."""
    if task.done():
        return
    task.cancel()
    await asyncio.wait({task}, timeout=PREFETCH_CLEANUP_SECONDS)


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
        self,
        occupation: Occupation,
        experience: Experience,
        previous_questions: Sequence[str] = (),
    ) -> QuestionResult:
        return await self._select_main(occupation, experience, [], previous_questions)

    async def next_question(
        self,
        occupation: Occupation,
        experience: Experience,
        next_step: int,
        max_questions: int,
        qa_history: Sequence[QaTurn],
        previous_questions: Sequence[str] = (),
    ) -> QuestionResult:
        history = sort_history(qa_history)
        if not history:
            return await self.first_question(occupation, experience, previous_questions)

        question_type = decide_question_type(history, next_step, max_questions)
        if question_type == QuestionType.MAIN:
            return await self._select_main(occupation, experience, history, previous_questions)
        # decide_question_type이 FOLLOW_UP을 고른 경우 마지막 문항은 항상 MAIN이다.
        if history[-1].question_type != QuestionType.MAIN:  # 방어: 꼬리 연속 금지
            return await self._select_main(occupation, experience, history, previous_questions)

        # 대체용 본질문 후보 조회를 LLM 호출과 동시에 시작한다(추측 실행)
        prefetch = asyncio.create_task(
            self._fetch_main_candidates(occupation, experience, history, previous_questions)
        )
        prefetch.add_done_callback(_retrieve_result)
        try:
            try:
                return await self._generate_follow_up(occupation, experience, history)
            except LLMError as exc:
                prefetch_ready = prefetch.done()
                logger.warning(
                    "follow-up generation failed, falling back to main question",
                    extra={"fallback": True, "errorType": type(exc).__name__},
                )
                waited = time.perf_counter()
                candidates = await prefetch
                wait_ms = round((time.perf_counter() - waited) * 1000)
                result = self._choose_main(occupation, experience, candidates)
                return replace(
                    result,
                    fallback=True,
                    fallback_prefetch_ready=prefetch_ready,
                    fallback_wait_ms=wait_ms,
                )
        finally:
            await _discard(prefetch)

    async def _generate_follow_up(
        self,
        occupation: Occupation,
        experience: Experience,
        history: list[QaTurn],
    ) -> QuestionResult:
        last_main = history[-1]  # next_question이 MAIN임을 확인했다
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
            ideal_answer_summary=basis.answer_summary if basis else None,
        )

    async def _select_main(
        self,
        occupation: Occupation,
        experience: Experience,
        history: list[QaTurn],
        previous_questions: Sequence[str],
    ) -> QuestionResult:
        """이미 낸 질문을 빼고 본질문을 고른다. 마지막 답변이 있으면 그와 가까운 질문을 고른다."""
        candidates = await self._fetch_main_candidates(
            occupation, experience, history, previous_questions
        )
        return self._choose_main(occupation, experience, candidates)

    async def _fetch_main_candidates(
        self,
        occupation: Occupation,
        experience: Experience,
        history: list[QaTurn],
        previous_questions: Sequence[str],
    ) -> _MainCandidates:
        """본질문 후보 조회(I/O만, rng 미사용). 후보가 나올 때까지 제외 목록을 단계별로 푼다.

        단계마다 유사도 후보를 먼저 찾고, 없으면 무작위 1건을 읽는다. 답변 임베딩은 한 번만 한다.
        """
        last_answer = history[-1].answer_text if history else ""
        embedding = (
            None
            if is_no_answer(last_answer)
            else await self._embedder.embed(truncate_answer(last_answer))
        )
        asked = [turn.question_text for turn in history]

        for exclude in exclusion_stages(asked, previous_questions):
            if embedding is not None:
                similar = await self._repository.search_similar(
                    embedding,
                    occupation,
                    experience,
                    exclude_question_texts=exclude,
                    limit=self._candidate_limit,
                )
                if similar:
                    return _MainCandidates(similar=list(similar), random_item=None)
            item = await self._repository.pick_random(
                occupation, experience, exclude_question_texts=exclude
            )
            if item is not None:
                return _MainCandidates(similar=[], random_item=item)
        return _MainCandidates(similar=[], random_item=None)

    def _choose_main(
        self, occupation: Occupation, experience: Experience, candidates: _MainCandidates
    ) -> QuestionResult:
        """후보에서 본질문을 고른다. 유사도 후보가 있으면 무작위, 없으면 무작위 조회 결과."""
        if candidates.similar:
            return _main_result(self._rng.choice(candidates.similar))
        if candidates.random_item is None:
            raise KnowledgeNotFoundError(occupation, experience)
        return _main_result(candidates.random_item)


def _main_result(item: KnowledgeItem) -> QuestionResult:
    return QuestionResult(
        question_type=QuestionType.MAIN,
        question_text=item.question_text,
        knowledge_id=item.idx,
        ideal_answer_summary=item.answer_summary,
    )

"""RAG 계층 인터페이스. 구현은 app/rag/embedder.py, app/rag/repository.py."""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol

from app.core.enums import Experience, Occupation

EMBEDDING_DIMENSION = 768


@dataclass(frozen=True, slots=True)
class KnowledgeItem:
    """interview_knowledge 한 행 (embedding 제외)."""

    idx: int
    occupation: str
    experience: str
    intent_category: str | None
    question_text: str
    ideal_answer: str
    answer_summary: str | None


class Embedder(Protocol):
    async def embed(self, text: str) -> list[float]:
        """정규화된 768차원 벡터를 반환한다. 이벤트 루프를 막지 않는다."""
        ...


class KnowledgeRepository(Protocol):
    """interview_knowledge 읽기 전용 저장소. `find_by_idx` 외의 조회는 직군·경력으로 필터링한다."""

    async def pick_random(
        self,
        occupation: Occupation,
        experience: Experience,
        exclude_question_texts: Sequence[str] = (),
    ) -> KnowledgeItem | None:
        """필터 안의 정규 행에서 무작위 1건. 제외 목록의 질문은 고르지 않는다. 없으면 None.

        정규 행: 원문이 같은 행 중 idx가 가장 작은 행.
        """
        ...

    async def search_similar(
        self,
        embedding: Sequence[float],
        occupation: Occupation,
        experience: Experience,
        exclude_question_texts: Sequence[str] = (),
        limit: int = 10,
    ) -> list[KnowledgeItem]:
        """정규 행만 코사인 거리(<=>) 오름차순. 제외 목록의 질문은 빼고 최대 limit건."""
        ...

    async def find_by_question_text(
        self,
        question_text: str,
        occupation: Occupation,
        experience: Experience,
    ) -> KnowledgeItem | None:
        """질문 원문이 정확히 같은 정규 행(가장 작은 idx). 꼬리질문 knowledgeId 역조회에 쓴다."""
        ...

    async def find_by_idx(self, idx: int) -> KnowledgeItem | None:
        """문항의 knowledge_idx로 한 행(채점용). 없으면 None, 접속 실패는 예외 그대로 던진다."""
        ...

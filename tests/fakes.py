"""단위 테스트 공용 가짜 구현. Docker·실제 모델 없이 QuestionService·API를 검증할 때 쓴다."""

from collections.abc import Sequence

from app.core.enums import Experience, Occupation
from app.rag.base import EMBEDDING_DIMENSION, KnowledgeItem


def make_item(
    idx: int,
    occupation: Occupation = Occupation.ICT,
    experience: Experience = Experience.EXPERIENCED,
) -> KnowledgeItem:
    """`질문 {idx}` / `모범 답안 {idx}` / `요약 {idx}`를 가진 지식 행."""
    return KnowledgeItem(
        idx=idx,
        occupation=occupation.value,
        experience=experience.value,
        intent_category=None,
        question_text=f"질문 {idx}",
        ideal_answer=f"모범 답안 {idx}",
        answer_summary=f"요약 {idx}",
    )


class FakeRepository:
    """`KnowledgeRepository` 가짜. 직군·경력·제외 목록 필터만 흉내 내고 호출 인자를 기록한다.

    - `pick_random`: 필터 결과의 첫 행(결정적).
    - `search_similar`: 필터 결과를 앞에서부터 limit건. `similar_enabled=False`면 빈 목록.
    """

    def __init__(self, items: Sequence[KnowledgeItem], similar_enabled: bool = True) -> None:
        self.items = list(items)
        self.similar_enabled = similar_enabled
        self.pick_calls: list[list[str]] = []
        self.search_calls: list[dict] = []
        self.find_calls: list[str] = []
        self.idx_calls: list[int] = []

    def _filtered(self, occupation, experience, exclude=()):
        return [
            item
            for item in self.items
            if item.occupation == occupation.value
            and item.experience == experience.value
            and item.question_text not in exclude
        ]

    async def pick_random(self, occupation, experience, exclude_question_texts=()):
        self.pick_calls.append(list(exclude_question_texts))
        candidates = self._filtered(occupation, experience, exclude_question_texts)
        return candidates[0] if candidates else None

    async def search_similar(
        self, embedding, occupation, experience, exclude_question_texts=(), limit=10
    ):
        self.search_calls.append(
            {"embedding": embedding, "exclude": list(exclude_question_texts), "limit": limit}
        )
        if not self.similar_enabled:
            return []
        return self._filtered(occupation, experience, exclude_question_texts)[:limit]

    async def find_by_question_text(self, question_text, occupation, experience):
        self.find_calls.append(question_text)
        for item in self._filtered(occupation, experience):
            if item.question_text == question_text:
                return item
        return None

    async def find_by_idx(self, idx):
        self.idx_calls.append(idx)
        return next((item for item in self.items if item.idx == idx), None)


class FakeEmbedder:
    """`Embedder` 가짜. 0 벡터를 돌려주고 입력 텍스트를 기록한다."""

    def __init__(self) -> None:
        self.texts: list[str] = []

    async def embed(self, text: str) -> list[float]:
        self.texts.append(text)
        return [0.0] * EMBEDDING_DIMENSION

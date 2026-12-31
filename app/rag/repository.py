"""interview_knowledge 읽기 전용 저장소 (psycopg3 async + raw SQL).

- 번호 조회(find_by_idx, 채점용) 외의 조회는 occupation·experience 필터를 건다.
- embedding 컬럼은 조회하지 않는다(검색 정렬에만 쓴다).
- 같은 직군·경력에 원문이 같은 행이 여러 개면 idx가 가장 작은 행을 정규 행으로 본다.
  본질문 선택(pick_random·search_similar)은 정규 행만 고르고, 역조회(find_by_question_text)도
  정규 행을 돌려주므로 꼬리질문 knowledgeId가 직전 본질문과 같다. (AIS-40)
- 쓰기·DDL 없음.
"""

from collections.abc import Mapping, Sequence
from typing import Any

import numpy as np
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from app.core.enums import Experience, Occupation
from app.rag.base import EMBEDDING_DIMENSION, KnowledgeItem

_COLUMNS = (
    "idx, occupation, experience, intent_category, question_text, ideal_answer, answer_summary"
)
_FILTER = "occupation = %(occupation)s AND experience = %(experience)s"
_EXCLUDE = "NOT (question_text = ANY(%(exclude)s::text[]))"
# 바깥 테이블 별칭은 k. 원문이 같은 행 중 idx가 더 작은 행이 있으면 정규 행이 아니다.
_CANONICAL = """NOT EXISTS (
    SELECT 1 FROM interview_knowledge dup
    WHERE dup.occupation = k.occupation
      AND dup.experience = k.experience
      AND dup.question_text = k.question_text
      AND dup.idx < k.idx
)"""

PICK_RANDOM_SQL = f"""
SELECT {_COLUMNS}
FROM interview_knowledge k
WHERE {_FILTER} AND {_EXCLUDE} AND {_CANONICAL}
ORDER BY random()
LIMIT 1
"""

SEARCH_SIMILAR_SQL = f"""
SELECT {_COLUMNS}
FROM interview_knowledge k
WHERE {_FILTER} AND {_EXCLUDE} AND {_CANONICAL}
ORDER BY embedding <=> %(embedding)s
LIMIT %(limit)s
"""

FIND_BY_QUESTION_TEXT_SQL = f"""
SELECT {_COLUMNS}
FROM interview_knowledge
WHERE {_FILTER} AND question_text = %(question_text)s
ORDER BY idx
LIMIT 1
"""

FIND_BY_IDX_SQL = f"SELECT {_COLUMNS} FROM interview_knowledge WHERE idx = %(idx)s"


def row_to_item(row: Mapping[str, Any]) -> KnowledgeItem:
    return KnowledgeItem(
        idx=int(row["idx"]),
        occupation=row["occupation"],
        experience=row["experience"],
        intent_category=row["intent_category"],
        question_text=row["question_text"],
        ideal_answer=row["ideal_answer"],
        answer_summary=row["answer_summary"],
    )


def filter_params(
    occupation: Occupation,
    experience: Experience,
    exclude_question_texts: Sequence[str] = (),
) -> dict[str, Any]:
    return {
        "occupation": occupation.value,
        "experience": experience.value,
        "exclude": list(exclude_question_texts),
    }


def to_query_vector(embedding: Sequence[float]) -> np.ndarray:
    vector = np.asarray(embedding, dtype=np.float32)
    if vector.shape != (EMBEDDING_DIMENSION,):
        raise ValueError(f"embedding shape {vector.shape} != ({EMBEDDING_DIMENSION},)")
    return vector


class PgKnowledgeRepository:
    """`KnowledgeRepository` 구현. 풀의 커넥션은 pgvector가 등록돼 있어야 한다(app.db.pool)."""

    def __init__(self, pool: AsyncConnectionPool) -> None:
        self._pool = pool

    async def _fetch_all(self, sql: str, params: Mapping[str, Any]) -> list[KnowledgeItem]:
        async with self._pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(sql, params)
            rows = await cur.fetchall()
        return [row_to_item(row) for row in rows]

    async def _fetch_one(self, sql: str, params: Mapping[str, Any]) -> KnowledgeItem | None:
        items = await self._fetch_all(sql, params)
        return items[0] if items else None

    async def pick_random(
        self,
        occupation: Occupation,
        experience: Experience,
        exclude_question_texts: Sequence[str] = (),
    ) -> KnowledgeItem | None:
        params = filter_params(occupation, experience, exclude_question_texts)
        return await self._fetch_one(PICK_RANDOM_SQL, params)

    async def search_similar(
        self,
        embedding: Sequence[float],
        occupation: Occupation,
        experience: Experience,
        exclude_question_texts: Sequence[str] = (),
        limit: int = 10,
    ) -> list[KnowledgeItem]:
        if limit <= 0:
            return []
        params = filter_params(occupation, experience, exclude_question_texts)
        params["embedding"] = to_query_vector(embedding)
        params["limit"] = limit
        return await self._fetch_all(SEARCH_SIMILAR_SQL, params)

    async def find_by_question_text(
        self,
        question_text: str,
        occupation: Occupation,
        experience: Experience,
    ) -> KnowledgeItem | None:
        params = filter_params(occupation, experience)
        params["question_text"] = question_text
        return await self._fetch_one(FIND_BY_QUESTION_TEXT_SQL, params)

    async def find_by_idx(self, idx: int) -> KnowledgeItem | None:
        return await self._fetch_one(FIND_BY_IDX_SQL, {"idx": idx})

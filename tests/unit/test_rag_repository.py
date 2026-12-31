"""PgKnowledgeRepository: DB 없이 SQL·파라미터 바인딩·행 매핑만 검증한다."""

from typing import Any

import numpy as np
import pytest

from app.core.enums import Experience, Occupation
from app.rag.base import EMBEDDING_DIMENSION, KnowledgeItem
from app.rag.repository import (
    _CANONICAL,
    FIND_BY_QUESTION_TEXT_SQL,
    PICK_RANDOM_SQL,
    SEARCH_SIMILAR_SQL,
    PgKnowledgeRepository,
    filter_params,
    row_to_item,
    to_query_vector,
)

ROW = {
    "idx": 306,
    "occupation": "SM",
    "experience": "NEW",
    "intent_category": None,
    "question_text": "살면서 힘들었던 점은?",
    "ideal_answer": "모범 답안",
    "answer_summary": None,
}


class FakeCursor:
    def __init__(self, rows: list[dict[str, Any]], calls: list[tuple[str, Any]]) -> None:
        self._rows = rows
        self._calls = calls

    async def __aenter__(self) -> "FakeCursor":
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None

    async def execute(self, sql: str, params: Any) -> None:
        self._calls.append((sql, params))

    async def fetchall(self) -> list[dict[str, Any]]:
        return self._rows


class FakeConnection:
    def __init__(self, cursor: FakeCursor) -> None:
        self._cursor = cursor

    async def __aenter__(self) -> "FakeConnection":
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None

    def cursor(self, row_factory: Any = None) -> FakeCursor:
        return self._cursor


class FakePool:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.calls: list[tuple[str, Any]] = []
        self._rows = rows

    def connection(self) -> FakeConnection:
        return FakeConnection(FakeCursor(self._rows, self.calls))


def test_row_to_item_maps_all_columns() -> None:
    assert row_to_item(ROW) == KnowledgeItem(
        idx=306,
        occupation="SM",
        experience="NEW",
        intent_category=None,
        question_text="살면서 힘들었던 점은?",
        ideal_answer="모범 답안",
        answer_summary=None,
    )


def test_filter_params_binds_enum_values_and_empty_exclude() -> None:
    params = filter_params(Occupation.ICT, Experience.EXPERIENCED)
    assert params == {"occupation": "ICT", "experience": "EXPERIENCED", "exclude": []}
    assert type(params["occupation"]) is str


def test_to_query_vector_rejects_wrong_dimension() -> None:
    assert to_query_vector([0.0] * EMBEDDING_DIMENSION).dtype == np.float32
    with pytest.raises(ValueError):
        to_query_vector([0.0] * 10)


@pytest.mark.parametrize("sql", [PICK_RANDOM_SQL, SEARCH_SIMILAR_SQL])
def test_selection_queries_restrict_to_canonical_rows(sql: str) -> None:
    """AIS-40: 본질문 선택은 같은 원문 중 최소 idx 행만 대상으로 한다."""
    assert _CANONICAL in sql


def test_reverse_lookup_query_has_no_canonical_clause() -> None:
    assert _CANONICAL not in FIND_BY_QUESTION_TEXT_SQL


@pytest.mark.parametrize("sql", [PICK_RANDOM_SQL, SEARCH_SIMILAR_SQL, FIND_BY_QUESTION_TEXT_SQL])
def test_all_queries_filter_occupation_and_experience_and_skip_embedding_column(sql: str) -> None:
    assert "occupation = %(occupation)s AND experience = %(experience)s" in sql
    select_list = sql.split("FROM")[0]
    assert "embedding" not in select_list


async def test_pick_random_returns_none_when_empty() -> None:
    pool = FakePool([])
    repo = PgKnowledgeRepository(pool)  # type: ignore[arg-type]
    assert await repo.pick_random(Occupation.BM, Experience.NEW, ["q1"]) is None
    sql, params = pool.calls[0]
    assert sql is PICK_RANDOM_SQL
    assert params["exclude"] == ["q1"]


async def test_search_similar_binds_vector_and_limit() -> None:
    pool = FakePool([ROW])
    repo = PgKnowledgeRepository(pool)  # type: ignore[arg-type]
    items = await repo.search_similar(
        [0.1] * EMBEDDING_DIMENSION, Occupation.SM, Experience.NEW, limit=5
    )
    assert [i.idx for i in items] == [306]
    sql, params = pool.calls[0]
    assert "ORDER BY embedding <=> %(embedding)s" in sql
    assert isinstance(params["embedding"], np.ndarray)
    assert params["limit"] == 5
    assert params["exclude"] == []


async def test_search_similar_non_positive_limit_skips_query() -> None:
    pool = FakePool([ROW])
    repo = PgKnowledgeRepository(pool)  # type: ignore[arg-type]
    assert (
        await repo.search_similar(
            [0.1] * EMBEDDING_DIMENSION, Occupation.SM, Experience.NEW, limit=0
        )
        == []
    )
    assert pool.calls == []


async def test_find_by_question_text_orders_by_idx() -> None:
    pool = FakePool([ROW])
    repo = PgKnowledgeRepository(pool)  # type: ignore[arg-type]
    item = await repo.find_by_question_text("살면서 힘들었던 점은?", Occupation.SM, Experience.NEW)
    assert item is not None and item.idx == 306
    sql, params = pool.calls[0]
    assert "ORDER BY idx" in sql
    assert params["question_text"] == "살면서 힘들었던 점은?"


async def test_find_by_idx_returns_item_or_none() -> None:
    pool = FakePool([ROW])
    item = await PgKnowledgeRepository(pool).find_by_idx(306)  # type: ignore[arg-type]
    assert item is not None and item.idx == 306
    sql, params = pool.calls[0]
    assert "embedding" not in sql
    assert params == {"idx": 306}
    assert await PgKnowledgeRepository(FakePool([])).find_by_idx(1) is None  # type: ignore[arg-type]

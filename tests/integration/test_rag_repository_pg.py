"""PgKnowledgeRepository를 실제 PostgreSQL+pgvector(Worker DB, 이 레포의 Alembic 스키마)에
붙여 검증한다.

단위 테스트(tests/unit/test_rag_repository.py)가 확인하지 못한 것: pgvector 타입 등록,
numpy 벡터 바인딩, 빈 제외 목록의 `::text[]` 캐스팅, 필터·정렬이 실제 SQL에서 맞게 동작하는지.
"""

import numpy as np
import psycopg
import pytest
from pgvector import Vector

from app.db.pool import create_pool
from app.rag.base import KnowledgeItem
from app.rag.repository import PgKnowledgeRepository
from tests.integration.conftest import (
    COMBO_EMPTY,
    COMBO_REPO_OTHER_EXP,
    COMBO_REPO_OTHER_OCC,
    COMBO_REPO_SQL,
    COMBO_SEMANTIC,
    SeedRow,
    delete_knowledge,
    insert_knowledge,
    unit_vector,
)

pytestmark = pytest.mark.integration

OCC, EXP = COMBO_REPO_SQL
# 같은 조합 안의 행. 벡터는 축 i의 단위 벡터라 질의 벡터와의 코사인 거리가 결정적이다.
QUESTIONS = [
    "데이터베이스 인덱스를 설계할 때 무엇을 고려하나요?",  # 축 0
    "트랜잭션 격리 수준을 설명해 주세요.",  # 축 1
    "캐시 무효화 전략을 설명해 주세요.",  # 축 2
    "장애 대응 경험을 말씀해 주세요.",  # 축 3
]
DUPLICATE_TEXT = QUESTIONS[3]  # 같은 원문 행을 하나 더 넣는다 (가장 작은 idx가 나와야 함)


@pytest.fixture(scope="module")
def seeded(worker_db):
    """{"main": [idx...], "duplicate": idx, "other_exp": idx, "other_occ": idx}"""
    combos = [COMBO_REPO_SQL, COMBO_REPO_OTHER_EXP, COMBO_REPO_OTHER_OCC]
    delete_knowledge(worker_db.conninfo, combos)
    main_ids = insert_knowledge(
        worker_db.conninfo,
        [
            SeedRow(
                OCC,
                EXP,
                text,
                f"모범 답안 {i}",
                unit_vector(i),
                intent_category="기술" if i == 0 else None,
                answer_summary="요약 0" if i == 0 else None,
            )
            for i, text in enumerate(QUESTIONS)
        ],
    )
    (duplicate_id,) = insert_knowledge(
        worker_db.conninfo,
        [SeedRow(OCC, EXP, DUPLICATE_TEXT, "중복 행의 모범 답안", unit_vector(3))],
    )
    # 다른 조합 행: 질의 벡터(축 0)와 완전히 같은 벡터, 같은 원문. 필터가 없으면 1위가 된다.
    other_exp_id, other_occ_id = insert_knowledge(
        worker_db.conninfo,
        [
            SeedRow(*COMBO_REPO_OTHER_EXP, QUESTIONS[0], "다른 경력", unit_vector(0)),
            SeedRow(*COMBO_REPO_OTHER_OCC, QUESTIONS[0], "다른 직군", unit_vector(0)),
        ],
    )
    yield {
        "main": main_ids,
        "duplicate": duplicate_id,
        "other_exp": other_exp_id,
        "other_occ": other_occ_id,
    }
    delete_knowledge(worker_db.conninfo, combos)


@pytest.fixture
def repo(worker_pool) -> PgKnowledgeRepository:
    return PgKnowledgeRepository(worker_pool)


def _query(index: int, noise_axis: int | None = None) -> list[float]:
    """축 index에 가깝고, noise_axis 쪽으로 약간 기운 정규화 벡터."""
    vector = unit_vector(index)
    if noise_axis is not None:
        vector = vector + 0.3 * unit_vector(noise_axis)
    vector = vector / np.linalg.norm(vector)
    return vector.tolist()


# --- 풀·타입 등록 ---


async def test_pool_registers_pgvector_type(worker_pool) -> None:
    """create_pool의 configure가 vector 타입을 등록해 조회 결과가 pgvector 객체로 온다."""
    async with worker_pool.connection() as conn, conn.cursor() as cur:
        await cur.execute("SELECT '[1,2,3]'::vector")
        (value,) = await cur.fetchone()
    assert not isinstance(value, str)
    assert np.allclose(
        np.asarray(value.to_list() if isinstance(value, Vector) else value), [1, 2, 3]
    )


async def test_pool_binds_numpy_array_as_vector(worker_pool) -> None:
    async with worker_pool.connection() as conn, conn.cursor() as cur:
        await cur.execute(
            "SELECT %(v)s <=> %(v)s, vector_dims(%(v)s)",
            {"v": np.asarray(unit_vector(5), dtype=np.float32)},
        )
        distance, dims = await cur.fetchone()
    assert distance == pytest.approx(0.0, abs=1e-6)
    assert dims == 768


async def test_pool_connections_have_statement_timeout(worker_pool) -> None:
    """create_pool이 conninfo options로 세션 statement_timeout을 설정한다 (기본 2000ms)."""
    async with worker_pool.connection() as conn, conn.cursor() as cur:
        await cur.execute("SHOW statement_timeout")
        (value,) = await cur.fetchone()
    assert value == "2s"


async def test_statement_timeout_cancels_slow_query(worker_db) -> None:
    """설정값을 줄이면 느린 문장이 서버에서 취소된다(QueryCanceled)."""
    pool = create_pool(worker_db.settings(db_statement_timeout_ms=100))
    await pool.open(wait=True, timeout=10)
    try:
        async with pool.connection() as conn:
            with pytest.raises(psycopg.errors.QueryCanceled):
                await conn.execute("SELECT pg_sleep(2)")
    finally:
        await pool.close()


async def test_plain_connection_without_register_cannot_bind_numpy(worker_db) -> None:
    """대조군: configure 없이는 numpy 배열을 vector로 보낼 수 없다 (등록이 실제로 필요함)."""
    async with await psycopg.AsyncConnection.connect(worker_db.conninfo) as conn:
        with pytest.raises(psycopg.Error):
            await conn.execute("SELECT %s::vector", (np.asarray(unit_vector(0)),))


# --- pick_random ---


async def test_pick_random_with_empty_exclude_returns_row_in_combo(repo, seeded) -> None:
    """빈 제외 목록(`ANY('{}'::text[])`)이 SQL 오류 없이 모든 행을 허용한다."""
    seen: set[int] = set()
    for _ in range(30):
        item = await repo.pick_random(OCC, EXP)
        assert item is not None
        assert (item.occupation, item.experience) == (OCC.value, EXP.value)
        seen.add(item.idx)
    # 중복 행은 비정규(idx가 더 큼)라 선택 대상이 아니다
    assert seeded["duplicate"] > seeded["main"][3]
    assert seen <= set(seeded["main"])
    assert len(seen) > 1  # ORDER BY random()


async def test_pick_random_applies_exclude_list(repo, seeded) -> None:
    exclude = QUESTIONS[:3]
    for _ in range(10):
        item = await repo.pick_random(OCC, EXP, exclude_question_texts=exclude)
        assert item is not None
        assert item.question_text == QUESTIONS[3]


async def test_pick_random_returns_none_when_all_excluded(repo, seeded) -> None:
    assert await repo.pick_random(OCC, EXP, exclude_question_texts=QUESTIONS) is None


async def test_pick_random_returns_none_for_empty_combo(repo, seeded) -> None:
    assert await repo.pick_random(*COMBO_EMPTY) is None


async def test_pick_random_filters_by_experience_and_occupation(repo, seeded) -> None:
    other_exp = await repo.pick_random(*COMBO_REPO_OTHER_EXP)
    other_occ = await repo.pick_random(*COMBO_REPO_OTHER_OCC)
    assert other_exp is not None and other_exp.idx == seeded["other_exp"]
    assert other_occ is not None and other_occ.idx == seeded["other_occ"]


# --- search_similar ---


async def test_search_similar_orders_by_cosine_distance(repo, seeded) -> None:
    items = await repo.search_similar(_query(1, noise_axis=2), OCC, EXP, limit=10)
    main = seeded["main"]
    assert items[0].idx == main[1]
    assert items[1].idx == main[2]
    # 나머지(축 0, 3)는 거리가 같아 순서는 보장하지 않는다. 비정규 중복 행은 빠진다.
    assert {i.idx for i in items[2:]} == {main[0], main[3]}
    assert seeded["duplicate"] not in {i.idx for i in items}


async def test_search_similar_filters_combo_even_if_other_rows_are_closer(repo, seeded) -> None:
    """다른 직군·경력 행이 질의 벡터와 완전히 같아도 결과에 들어가지 않는다."""
    items = await repo.search_similar(_query(0), OCC, EXP, limit=10)
    ids = [i.idx for i in items]
    assert ids[0] == seeded["main"][0]
    assert seeded["other_exp"] not in ids
    assert seeded["other_occ"] not in ids
    assert all((i.occupation, i.experience) == (OCC.value, EXP.value) for i in items)


async def test_search_similar_with_empty_exclude_and_limit(repo, seeded) -> None:
    items = await repo.search_similar(_query(0), OCC, EXP, exclude_question_texts=[], limit=2)
    assert len(items) == 2


async def test_search_similar_applies_exclude_list(repo, seeded) -> None:
    items = await repo.search_similar(
        _query(0), OCC, EXP, exclude_question_texts=[QUESTIONS[0], QUESTIONS[3]], limit=10
    )
    # 원문이 같은 중복 행도 함께 빠진다. 축 0 질의에서 남은 두 행은 거리가 같다.
    assert sorted(i.question_text for i in items) == sorted([QUESTIONS[1], QUESTIONS[2]])


async def test_search_similar_returns_empty_list_for_empty_combo(repo, seeded) -> None:
    assert await repo.search_similar(_query(0), *COMBO_EMPTY) == []


async def test_search_similar_maps_all_columns(repo, seeded) -> None:
    (item,) = await repo.search_similar(_query(0), OCC, EXP, limit=1)
    assert item == KnowledgeItem(
        idx=seeded["main"][0],
        occupation=OCC.value,
        experience=EXP.value,
        intent_category="기술",
        question_text=QUESTIONS[0],
        ideal_answer="모범 답안 0",
        answer_summary="요약 0",
    )


# --- 정규 행 (AIS-40: 같은 원문이면 가장 작은 idx 행만 본질문 후보) ---


async def test_pick_random_never_returns_non_canonical_duplicate(repo, seeded) -> None:
    """다른 행을 모두 제외해 중복 원문만 남겨도 정규(작은 idx) 행만 나온다."""
    assert seeded["duplicate"] > seeded["main"][3]
    for _ in range(20):
        item = await repo.pick_random(OCC, EXP, exclude_question_texts=QUESTIONS[:3])
        assert item is not None
        assert item.idx == seeded["main"][3]


async def test_search_similar_prefers_canonical_row_even_if_duplicate_is_closest(
    repo, seeded
) -> None:
    """질의가 중복 행 벡터(축 3)와 정확히 같아도 비정규 행 대신 정규 행이 나온다."""
    items = await repo.search_similar(_query(3), OCC, EXP, limit=10)
    ids = [i.idx for i in items]
    assert ids[0] == seeded["main"][3]
    assert seeded["duplicate"] not in ids
    assert len(set(i.question_text for i in items)) == len(items)


async def test_canonical_is_decided_within_occupation_and_experience(repo, seeded) -> None:
    """같은 원문이 다른 직군·경력에 더 작은 idx로 있어도 그 조합 안에서는 그 행이 정규다."""
    # other_exp/other_occ는 QUESTIONS[0]과 같은 원문이지만 idx가 main[0]보다 크다.
    # 반대로 main[0]이 더 작아도 다른 조합 행이 가려지면 안 된다.
    assert seeded["other_exp"] > seeded["main"][0]
    other_exp = await repo.search_similar(_query(0), *COMBO_REPO_OTHER_EXP, limit=10)
    other_occ = await repo.search_similar(_query(0), *COMBO_REPO_OTHER_OCC, limit=10)
    assert [i.idx for i in other_exp] == [seeded["other_exp"]]
    assert [i.idx for i in other_occ] == [seeded["other_occ"]]


async def test_selected_main_knowledge_id_matches_reverse_lookup(repo, seeded) -> None:
    """선택 쿼리가 돌려준 행 idx와 원문 역조회 idx가 항상 같다 (꼬리질문 knowledgeId 일치)."""
    items = await repo.search_similar(_query(0), OCC, EXP, limit=10)
    for item in items:
        found = await repo.find_by_question_text(item.question_text, OCC, EXP)
        assert found is not None and found.idx == item.idx


# --- find_by_question_text ---


async def test_find_by_question_text_exact_match(repo, seeded) -> None:
    item = await repo.find_by_question_text(QUESTIONS[1], OCC, EXP)
    assert item is not None
    assert item.idx == seeded["main"][1]
    assert item.ideal_answer == "모범 답안 1"


async def test_find_by_question_text_duplicate_returns_smallest_idx(repo, seeded) -> None:
    item = await repo.find_by_question_text(DUPLICATE_TEXT, OCC, EXP)
    assert item is not None
    assert item.idx == min(seeded["main"][3], seeded["duplicate"])


async def test_find_by_question_text_respects_combo_filter(repo, seeded) -> None:
    same_text_other_exp = await repo.find_by_question_text(QUESTIONS[0], *COMBO_REPO_OTHER_EXP)
    assert same_text_other_exp is not None
    assert same_text_other_exp.idx == seeded["other_exp"]
    assert await repo.find_by_question_text(QUESTIONS[1], *COMBO_REPO_OTHER_EXP) is None


async def test_find_by_question_text_returns_none_when_missing(repo, seeded) -> None:
    assert await repo.find_by_question_text("지식에 없는 질문", OCC, EXP) is None
    # 부분 일치는 일치가 아니다
    assert await repo.find_by_question_text(QUESTIONS[0][:-1], OCC, EXP) is None


# --- 실제 임베딩 모델로 의미 유사도 정렬 ---

SEMANTIC_QUESTIONS = [
    "데이터베이스 인덱스를 설계할 때 어떤 점을 고려하시나요?",
    "팀원과 의견 충돌이 있을 때 어떻게 해결하셨나요?",
    "대용량 트래픽을 처리하기 위한 캐시 전략을 설명해 주세요.",
    "가장 기억에 남는 실패 경험과 그로부터 배운 점은 무엇인가요?",
]


@pytest.fixture(scope="module")
async def semantic_seeded(worker_db, embedder):
    delete_knowledge(worker_db.conninfo, [COMBO_SEMANTIC])
    vectors = [await embedder.embed(text) for text in SEMANTIC_QUESTIONS]
    ids = insert_knowledge(
        worker_db.conninfo,
        [
            SeedRow(*COMBO_SEMANTIC, text, f"모범 답안 {i}", vector)
            for i, (text, vector) in enumerate(zip(SEMANTIC_QUESTIONS, vectors, strict=True))
        ],
    )
    yield ids
    delete_knowledge(worker_db.conninfo, [COMBO_SEMANTIC])


@pytest.mark.embedding
@pytest.mark.parametrize(
    ("answer", "expected_index"),
    [
        ("조회 패턴을 보고 B-tree 인덱스를 어떤 컬럼에 걸지 정했습니다.", 0),
        ("동료와 생각이 달라 갈등이 생겼을 때 대화로 조율했습니다.", 1),
        ("트래픽이 몰려서 Redis 캐시를 앞단에 두고 처리량을 늘렸습니다.", 2),
    ],
)
async def test_search_similar_ranks_semantically_closest_first(
    repo, embedder, semantic_seeded, answer: str, expected_index: int
) -> None:
    embedding = await embedder.embed(answer)
    items = await repo.search_similar(embedding, *COMBO_SEMANTIC, limit=4)
    assert len(items) == 4
    assert items[0].idx == semantic_seeded[expected_index]


@pytest.mark.embedding
async def test_embedder_output_matches_vector_column(worker_pool, embedder) -> None:
    """실제 모델 출력이 vector(768)에 그대로 바인딩되고 정규화돼 있다."""
    embedding = await embedder.embed(SEMANTIC_QUESTIONS[0])
    assert np.linalg.norm(embedding) == pytest.approx(1.0, abs=1e-4)
    async with worker_pool.connection() as conn, conn.cursor() as cur:
        await cur.execute(
            "SELECT vector_dims(%(v)s::vector), %(v)s::vector <=> %(v)s::vector",
            {"v": np.asarray(embedding, dtype=np.float32)},
        )
        dims, distance = await cur.fetchone()
    assert dims == 768
    assert distance == pytest.approx(0.0, abs=1e-5)

"""AI Worker 전용 DB(AIS-105): Alembic 스키마·실행 규칙과 `WORKER_DB_NAME`이 없을 때의 동작."""

from dataclasses import replace

import psycopg
import pytest
from httpx import ASGITransport, AsyncClient

import app.main as app_main
from app.core.config import get_settings
from app.llm.pg_coordination import LOCK_CLASS
from tests.integration.conftest import (
    COMBO_E2E,
    DB_USER,
    SeedRow,
    apply_flyway,
    insert_knowledge,
    run_alembic,
    start_alembic,
    unit_vector,
)

pytestmark = pytest.mark.integration


def dump_schema(container, dbname: str) -> str:
    """pg_dump의 interview_knowledge 정의(컬럼·타입·NULL·기본값·시퀀스·기본키·인덱스)."""
    code, output = container.exec(
        f"pg_dump -U {DB_USER} -d {dbname} -s -O -x -t public.interview_knowledge".split()
    )
    text = output.decode()
    assert code == 0, text
    # \restrict·\unrestrict 줄의 토큰은 실행할 때마다 다르다
    return "\n".join(line for line in text.splitlines() if not line.startswith("\\"))


def test_schema_is_identical_to_flyway_table(postgres_container, postgres, worker_db):
    """데이터를 pg_dump로 번호까지 복사하므로 구조와 이름이 모두 같아야 한다.

    backend가 옛 테이블을 지우면(2-1 문서 5-6의 5단계) 비교 대상이 없어지므로 이 테스트도 지운다.
    """
    expected = dump_schema(postgres_container, postgres.dbname)
    for name in (
        "interview_knowledge_idx_seq",
        "interview_knowledge_pkey",
        "idx_knowledge_occ_exp",
        "idx_knowledge_embedding_hnsw",
        "public.vector(768) NOT NULL",
    ):
        assert name in expected
    assert dump_schema(postgres_container, worker_db.dbname) == expected


def tables(conninfo: str) -> set[str]:
    with psycopg.connect(conninfo) as conn:
        rows = conn.execute("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
        return {name for (name,) in rows}


def test_concurrent_upgrades_and_head_check(create_worker_db, tmp_path):
    db = create_worker_db("worker_concurrent")
    env = db.env("WORKER_")
    assert run_alembic(tmp_path, env, "current", "--check-heads")[0] != 0  # 아직 적용 전
    assert tables(db.conninfo) == set()  # 확인만으로는 아무것도 만들지 않는다

    with psycopg.connect(db.conninfo) as conn:
        # LLM 게이트가 자리를 잡고 있어도 마이그레이션은 기다리지 않는다
        conn.execute("SELECT pg_advisory_lock(%s, 0)", (LOCK_CLASS,))
        running = [start_alembic(tmp_path, env, "upgrade", "head") for _ in range(3)]
        outputs = [process.communicate(timeout=60)[0] for process in running]
    assert [process.returncode for process in running] == [0, 0, 0], outputs
    assert sum("Running upgrade" in output for output in outputs) == 1  # 한 곳만 적용했다

    code, output = run_alembic(tmp_path, env, "upgrade", "head")  # 다시 실행해도 할 일이 없다
    assert code == 0 and "Running upgrade" not in output
    assert run_alembic(tmp_path, env, "current", "--check-heads")[0] == 0
    assert tables(db.conninfo) == {"alembic_version", "interview_knowledge"}


@pytest.mark.parametrize("worker_env", [{}, {"WORKER_DB_NAME": ""}])
def test_migration_refuses_without_worker_db_name(postgres, tmp_path, worker_env):
    code, output = run_alembic(tmp_path, {**postgres.env(), **worker_env}, "upgrade", "head")
    assert code != 0
    assert "WORKER_DB_NAME" in output
    assert "alembic_version" not in tables(postgres.conninfo)


def test_migration_leaves_interview_db_untouched(postgres, tmp_path):
    """WORKER_DB_NAME에 면접 DB를 잘못 넣어도 이미 있는 테이블 때문에 실패하고 모두 롤백된다."""
    code, output = run_alembic(tmp_path, postgres.env("WORKER_"), "upgrade", "head")
    assert code != 0
    assert "already exists" in output
    assert "alembic_version" not in tables(postgres.conninfo)


async def test_without_worker_db_name_uses_interview_db_only(postgres, embedder, monkeypatch):
    """되돌리는 방법: WORKER_DB_NAME이 없으면 예전처럼 면접 DB의 지식을 읽고 풀도 하나만 연다."""
    legacy = replace(postgres, dbname="interview_legacy")
    with psycopg.connect(postgres.conninfo, autocommit=True) as conn:
        conn.execute(f"CREATE DATABASE {legacy.dbname}")
    apply_flyway(legacy.conninfo)
    question = SeedRow(*COMBO_E2E, "옛 테이블의 질문", "모범 답안", unit_vector(1))
    [idx] = insert_knowledge(legacy.conninfo, [question])

    pools = []

    def spy_create_pool(settings, create=app_main.create_pool):
        pools.append(create(settings))
        return pools[-1]

    monkeypatch.delenv("WORKER_DB_NAME", raising=False)
    # 이름이 없으면 나머지 WORKER_DB_*는 무시한다
    for key, value in {**legacy.env(), "WORKER_DB_HOST": "nowhere", "WORKER_DB_PORT": "1"}.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("LLM_PROVIDER", "fake")
    monkeypatch.setattr(app_main, "create_pool", spy_create_pool)
    monkeypatch.setattr(app_main, "SentenceTransformerEmbedder", lambda name: embedder)
    get_settings.cache_clear()
    try:
        application = app_main.create_app()
        async with (
            application.router.lifespan_context(application),
            AsyncClient(transport=ASGITransport(app=application), base_url="http://test") as client,
        ):
            occupation, experience = COMBO_E2E
            response = await client.post(
                "/ai/v1/questions/first",
                json={
                    "occupation": occupation.value,
                    "experience": experience.value,
                    "previousQuestions": [],
                },
            )
    finally:
        get_settings.cache_clear()
    assert response.status_code == 200
    assert response.json()["knowledgeId"] == idx
    assert len(pools) == 1

"""AI Worker 전용 DB: Alembic 스키마와 실행 규칙."""

import psycopg
import pytest

from app.llm.pg_coordination import LOCK_CLASS
from tests.integration.conftest import run_alembic, start_alembic

pytestmark = pytest.mark.integration


def test_schema_names_and_vector_type(worker_db):
    """data-pipeline이 이 이름들로 적재하고(번호는 시퀀스가 이어서 만든다), 차원은 모델과 같다."""
    with psycopg.connect(worker_db.conninfo) as conn:
        embedding, sequence = conn.execute(
            "SELECT format_type(atttypid, atttypmod) || CASE WHEN attnotnull THEN ' NOT NULL' END,"
            " pg_get_serial_sequence('interview_knowledge', 'idx') FROM pg_attribute"
            " WHERE attrelid = 'interview_knowledge'::regclass AND attname = 'embedding'"
        ).fetchone()
        indexes = {
            name
            for (name,) in conn.execute(
                "SELECT indexname FROM pg_indexes WHERE tablename = 'interview_knowledge'"
            )
        }
    assert embedding == "vector(768) NOT NULL"
    assert sequence == "public.interview_knowledge_idx_seq"
    assert indexes == {
        "interview_knowledge_pkey",
        "idx_knowledge_occ_exp",
        "idx_knowledge_embedding_hnsw",
    }


def tables(conninfo: str) -> set[str]:
    with psycopg.connect(conninfo) as conn:
        rows = conn.execute("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
        return {name for (name,) in rows}


def test_concurrent_upgrades_and_head_check(create_worker_db, tmp_path):
    db = create_worker_db("worker_concurrent")
    env = db.env()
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


def test_migration_refuses_interview_db(create_worker_db, tmp_path):
    """WORKER_DB_NAME에 면접 DB를 잘못 넣으면 접속하기 전에 거부한다."""
    db = create_worker_db("ai_interview")
    code, output = run_alembic(tmp_path, db.env(), "upgrade", "head")
    assert code != 0
    assert "WORKER_DB_NAME" in output
    assert db.password not in output
    assert tables(db.conninfo) == set()


def test_migration_uses_shared_connection_values_and_defaults(worker_db, tmp_path):
    """gitops 실행 방식: 주소는 DB_*로, 이름·계정은 기본값으로 받는다."""
    env = {
        "DB_HOST": worker_db.host,
        "DB_PORT": str(worker_db.port),
        "DB_PASSWORD": "다른 서비스 비밀번호",
        "WORKER_DB_PASSWORD": worker_db.password,
    }
    code, output = run_alembic(tmp_path, env, "current", "--check-heads")
    assert code == 0, output

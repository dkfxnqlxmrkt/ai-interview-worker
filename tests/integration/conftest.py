"""통합 테스트 공용 fixture.

- 세션 범위로 `pgvector/pgvector:pg17` 컨테이너 1개를 띄운다. `postgres`는 DB·계정을 만드는
  관리자 접속이고, Worker DB(`worker_db`, `worker_pool`, `knowledge_repo`)는 관리자 권한이 없는
  계정으로 이 레포의 Alembic을 실행해 만든다. 이름과 계정은 배포와 같은 설정 기본값이다.
- 컨테이너는 이 테스트 세션 전용이다. 그래도 모듈마다 직군·경력 조합을 나눠 써서 서로의
  데이터에 의존하지 않게 한다. (조합 배정은 아래 COMBO_* 상수)
- Docker가 없으면 사유를 남기고 건너뛴다.
"""

import os
import subprocess
import sys
from collections.abc import AsyncIterator, Callable, Iterator, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import numpy as np
import psycopg
import pytest
import pytest_asyncio
from psycopg_pool import AsyncConnectionPool

from app.core.config import Settings
from app.core.enums import Experience, Occupation
from app.db.pool import create_pool
from app.rag.repository import PgKnowledgeRepository

POSTGRES_IMAGE = "pgvector/pgvector:pg17"
ADMIN_DB_NAME = "admin_test"
ADMIN_USER = "admin_test"
ADMIN_PASSWORD = "admin_test_pw"
WORKER_DB_NAME = "ai_interview_worker"
WORKER_ROLE = "ai_interview_worker"
WORKER_PASSWORD = "worker_only_pw"

REPO_ROOT = Path(__file__).resolve().parents[2]
# 모듈별 직군·경력 조합 배정 (같은 컨테이너를 쓰므로 겹치지 않게 한다)
COMBO_REPO_SQL = (Occupation.ICT, Experience.EXPERIENCED)  # test_rag_repository_pg: SQL 검증
COMBO_REPO_OTHER_EXP = (Occupation.ICT, Experience.NEW)  # 같은 직군, 다른 경력 (필터 확인)
COMBO_REPO_OTHER_OCC = (Occupation.BM, Experience.EXPERIENCED)  # 다른 직군, 같은 경력
COMBO_SEMANTIC = (Occupation.PS, Experience.EXPERIENCED)  # 실제 모델 유사도 정렬
COMBO_E2E = (Occupation.RND, Experience.EXPERIENCED)  # 엔드투엔드
COMBO_EMPTY = (Occupation.MM, Experience.NEW)  # 아무도 시드하지 않는다


def _docker_unavailable_reason() -> str | None:
    try:
        import docker

        docker.from_env().ping()
    except Exception as exc:
        return f"Docker를 쓸 수 없다 ({type(exc).__name__})"
    return None


@dataclass(frozen=True)
class DbInfo:
    host: str
    port: int
    dbname: str
    user: str
    password: str

    @property
    def conninfo(self) -> str:
        return psycopg.conninfo.make_conninfo(
            host=self.host,
            port=self.port,
            dbname=self.dbname,
            user=self.user,
            password=self.password,
        )

    def env(self) -> dict[str, str]:
        """`WORKER_DB_*` 환경변수."""
        return {
            "WORKER_DB_HOST": self.host,
            "WORKER_DB_PORT": str(self.port),
            "WORKER_DB_NAME": self.dbname,
            "WORKER_DB_USER": self.user,
            "WORKER_DB_PASSWORD": self.password,
        }

    def settings(self, **overrides) -> Settings:
        return Settings(**{key.lower(): value for key, value in self.env().items()}, **overrides)


def start_alembic(cwd: Path, env: dict[str, str], *args: str) -> subprocess.Popen[str]:
    """배포와 같은 CLI를 별도 프로세스로 띄운다.

    `cwd`는 빈 폴더여야 한다. 레포 루트에서 돌리면 개발자 PC의 env 파일을 읽어 실제 DB에
    붙을 수 있다.
    """
    base = {k: v for k, v in os.environ.items() if not k.startswith(("DB_", "WORKER_DB_"))}
    return subprocess.Popen(
        [sys.executable, "-m", "alembic", "-c", str(REPO_ROOT / "alembic.ini"), *args],
        cwd=cwd,
        env={**base, **env},
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )


def run_alembic(cwd: Path, env: dict[str, str], *args: str) -> tuple[int, str]:
    process = start_alembic(cwd, env, *args)
    output, _ = process.communicate(timeout=60)
    return process.returncode, output


@pytest.fixture(scope="session")
def postgres_container() -> Iterator[Any]:
    reason = _docker_unavailable_reason()
    if reason:
        pytest.skip(reason)

    try:
        from testcontainers.community.postgres import PostgresContainer
    except ImportError:  # testcontainers < 4.14
        from testcontainers.postgres import PostgresContainer

    container = PostgresContainer(
        POSTGRES_IMAGE, username=ADMIN_USER, password=ADMIN_PASSWORD, dbname=ADMIN_DB_NAME
    )
    with container:
        yield container


@pytest.fixture(scope="session")
def postgres(postgres_container) -> DbInfo:
    """DB와 계정을 만드는 관리자 접속."""
    return DbInfo(
        host=postgres_container.get_container_host_ip(),
        port=int(postgres_container.get_exposed_port(5432)),
        dbname=ADMIN_DB_NAME,
        user=ADMIN_USER,
        password=ADMIN_PASSWORD,
    )


@pytest.fixture(scope="session")
def create_worker_db(postgres: DbInfo) -> Callable[[str], DbInfo]:
    """infra·gitops의 관리자 작업처럼 일반 계정 소유의 빈 DB와 vector 확장을 만든다."""
    with psycopg.connect(postgres.conninfo, autocommit=True) as conn:
        conn.execute(f"CREATE ROLE {WORKER_ROLE} LOGIN PASSWORD '{WORKER_PASSWORD}'")

    def create(name: str) -> DbInfo:
        with psycopg.connect(postgres.conninfo, autocommit=True) as conn:
            conn.execute(f"CREATE DATABASE {name} OWNER {WORKER_ROLE}")
            conn.execute(f"REVOKE CONNECT, TEMPORARY ON DATABASE {name} FROM PUBLIC")
        with psycopg.connect(replace(postgres, dbname=name).conninfo, autocommit=True) as conn:
            conn.execute("CREATE EXTENSION vector")
        return replace(postgres, dbname=name, user=WORKER_ROLE, password=WORKER_PASSWORD)

    return create


@pytest.fixture(scope="session")
def worker_db(create_worker_db, tmp_path_factory) -> DbInfo:
    """AI Worker 전용 DB. 스키마는 이 레포의 Alembic이 만든다."""
    info = create_worker_db(WORKER_DB_NAME)
    code, output = run_alembic(tmp_path_factory.mktemp("alembic"), info.env(), "upgrade", "head")
    assert code == 0, output
    return info


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def kafka_bootstrap() -> AsyncIterator[str]:
    """Kafka 통합 테스트 모듈이 함께 쓰는 브로커(세션 범위). 모든 토픽을 3파티션으로 만든다.

    런타임(Consumer)은 모듈마다 따로 띄우고 모듈이 끝나면 내린다. 같은 Consumer Group 이름을
    쓰므로 다음 모듈의 런타임은 앞 모듈이 커밋한 오프셋부터 읽는다.
    """
    reason = _docker_unavailable_reason()
    if reason:
        pytest.skip(reason)
    from tests.integration.kafka_support import create_topics, kafka_container

    with kafka_container() as bootstrap:
        await create_topics(bootstrap)
        yield bootstrap


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def worker_pool(worker_db: DbInfo) -> AsyncIterator[AsyncConnectionPool]:
    """Worker DB 풀. 앱과 같은 `create_pool`(configure에서 pgvector 등록)로 만든다."""
    pool = create_pool(worker_db.settings())
    await pool.open(wait=True, timeout=10)
    try:
        yield pool
    finally:
        await pool.close()


@pytest.fixture(scope="session")
def knowledge_repo(worker_pool: AsyncConnectionPool) -> PgKnowledgeRepository:
    return PgKnowledgeRepository(worker_pool)


def unit_vector(index: int, dim: int = 768) -> np.ndarray:
    vector = np.zeros(dim, dtype=np.float32)
    vector[index] = 1.0
    return vector


@dataclass(frozen=True)
class SeedRow:
    occupation: Occupation
    experience: Experience
    question_text: str
    ideal_answer: str
    embedding: Sequence[float]
    intent_category: str | None = None
    answer_summary: str | None = None


def insert_knowledge(conninfo: str, rows: Sequence[SeedRow]) -> list[int]:
    """Worker DB의 interview_knowledge에 행을 넣고 idx 목록을 입력 순서대로 돌려준다.

    시드는 앱 코드(풀 configure)와 독립적으로, 벡터를 pgvector 텍스트 표현으로 넣는다.
    """
    ids: list[int] = []
    with psycopg.connect(conninfo, autocommit=True) as conn:
        for row in rows:
            literal = "[" + ",".join(repr(float(v)) for v in row.embedding) + "]"
            cur = conn.execute(
                """
                INSERT INTO interview_knowledge
                    (occupation, experience, intent_category, question_text, ideal_answer,
                     answer_summary, embedding)
                VALUES (%s, %s, %s, %s, %s, %s, %s::vector)
                RETURNING idx
                """,
                (
                    row.occupation.value,
                    row.experience.value,
                    row.intent_category,
                    row.question_text,
                    row.ideal_answer,
                    row.answer_summary,
                    literal,
                ),
            )
            ids.append(cur.fetchone()[0])
    return ids


def delete_knowledge(conninfo: str, combos: Sequence[tuple[Occupation, Experience]]) -> None:
    with psycopg.connect(conninfo, autocommit=True) as conn:
        for occupation, experience in combos:
            conn.execute(
                "DELETE FROM interview_knowledge WHERE occupation = %s AND experience = %s",
                (occupation.value, experience.value),
            )


@pytest.fixture(scope="session")
def embedder():
    """실제 임베딩 모델(jhgan/ko-sroberta-multitask). 로컬 캐시가 없으면 내려받는다."""
    from app.rag.embedder import SentenceTransformerEmbedder

    return SentenceTransformerEmbedder(Settings().embedding_model_name)

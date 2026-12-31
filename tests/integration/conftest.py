"""통합 테스트 공용 fixture.

- 세션 범위로 `pgvector/pgvector:pg17` 컨테이너 1개를 띄우고 배포와 같이 DB를 둘로 나눈다(AIS-105).
  - 면접 DB(`postgres`, `pool`): backend Flyway SQL(`../ai-interview-backend/.../V*.sql`)을 버전
    번호 순으로 적용한다. 옛 `interview_knowledge`는 비워 둔다. 지식 조회가 옛 테이블을
    읽으면 테스트가 실패한다.
  - Worker DB(`worker_db`, `worker_pool`, `knowledge_repo`): 관리자 권한이 없는 계정으로 이 레포의
    Alembic을 실행해 만든다. 지식 시드(`insert_knowledge`)는 여기에만 넣는다.
- 컨테이너는 이 테스트 세션 전용이다. 그래도 모듈마다 직군·경력 조합을 나눠 써서 서로의
  데이터에 의존하지 않게 한다. (조합 배정은 아래 COMBO_* 상수)
- Docker나 backend 레포가 없으면 사유를 남기고 건너뛴다.
"""

import itertools
import os
import re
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
DB_NAME = "ai_interview_test"
DB_USER = "worker_test"
DB_PASSWORD = "worker_test_pw"
WORKER_ROLE = "ai_interview_worker"
WORKER_PASSWORD = "worker_only_pw"

REPO_ROOT = Path(__file__).resolve().parents[2]
MIGRATION_DIR = (
    REPO_ROOT.parent / "ai-interview-backend" / "src" / "main" / "resources" / "db" / "migration"
)
_VERSION = re.compile(r"^V(\d+)__.+\.sql$")

# 모듈별 직군·경력 조합 배정 (같은 컨테이너를 쓰므로 겹치지 않게 한다)
COMBO_REPO_SQL = (Occupation.ICT, Experience.EXPERIENCED)  # test_rag_repository_pg: SQL 검증
COMBO_REPO_OTHER_EXP = (Occupation.ICT, Experience.NEW)  # 같은 직군, 다른 경력 (필터 확인)
COMBO_REPO_OTHER_OCC = (Occupation.BM, Experience.EXPERIENCED)  # 다른 직군, 같은 경력
COMBO_SEMANTIC = (Occupation.PS, Experience.EXPERIENCED)  # 실제 모델 유사도 정렬
COMBO_E2E = (Occupation.RND, Experience.EXPERIENCED)  # 엔드투엔드
COMBO_EMPTY = (Occupation.MM, Experience.NEW)  # 아무도 시드하지 않는다

_user_numbers = itertools.count(1)


def next_user_idx() -> int:
    """테스트끼리 겹치지 않는 회원 번호. 회원 테이블은 계정 서비스에 있어 행을 만들지 않는다."""
    return next(_user_numbers)


def migration_files(directory: Path = MIGRATION_DIR) -> list[Path]:
    """`V{n}__*.sql`을 n(정수) 오름차순으로. 문자열 정렬이면 V10이 V2보다 앞선다."""
    files = []
    for path in directory.glob("V*.sql"):
        match = _VERSION.match(path.name)
        if match:
            files.append((int(match.group(1)), path))
    return [path for _, path in sorted(files)]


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

    def settings(self, **overrides) -> Settings:
        return Settings(
            db_host=self.host,
            db_port=self.port,
            db_name=self.dbname,
            db_user=self.user,
            db_password=self.password,
            **overrides,
        )

    def env(self, prefix: str = "") -> dict[str, str]:
        """`DB_*`(접두어를 주면 `WORKER_DB_*`) 환경변수."""
        return {
            f"{prefix}DB_HOST": self.host,
            f"{prefix}DB_PORT": str(self.port),
            f"{prefix}DB_NAME": self.dbname,
            f"{prefix}DB_USER": self.user,
            f"{prefix}DB_PASSWORD": self.password,
        }

    def as_worker_db(self) -> dict[str, Any]:
        """면접 DB의 `settings(...)`에 넘길 `worker_db_*` 값."""
        return {key.lower(): value for key, value in self.env("WORKER_").items()}


def apply_flyway(conninfo: str) -> None:
    with psycopg.connect(conninfo, autocommit=True) as conn:
        for path in migration_files():
            # 파라미터 없는 execute는 simple query 프로토콜이라 여러 문장을 한 번에 실행한다.
            conn.execute(path.read_text(encoding="utf-8"))


def start_alembic(cwd: Path, env: dict[str, str], *args: str) -> subprocess.Popen[str]:
    """배포와 같은 CLI를 별도 프로세스로 띄운다.

    `cwd`는 빈 폴더여야 한다. 레포 루트에서 돌리면 개발자 PC의 env 파일을 읽어 실제 DB에
    붙을 수 있다.
    """
    base = {k: v for k, v in os.environ.items() if not k.startswith(("DB_", "WORKER_DB_"))}
    return subprocess.Popen(
        [sys.executable, "-m", "alembic", "-c", str(REPO_ROOT / "alembic.ini"), *args],
        cwd=cwd,
        env={**base, "DB_PASSWORD": "unused", **env},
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
    if not MIGRATION_DIR.is_dir():
        pytest.skip(f"backend Flyway 마이그레이션 디렉터리가 없다: {MIGRATION_DIR}")
    if not migration_files():
        pytest.skip(f"V*.sql 마이그레이션이 없다: {MIGRATION_DIR}")
    reason = _docker_unavailable_reason()
    if reason:
        pytest.skip(reason)

    try:
        from testcontainers.community.postgres import PostgresContainer
    except ImportError:  # testcontainers < 4.14
        from testcontainers.postgres import PostgresContainer

    container = PostgresContainer(
        POSTGRES_IMAGE, username=DB_USER, password=DB_PASSWORD, dbname=DB_NAME
    )
    with container:
        yield container


@pytest.fixture(scope="session")
def postgres(postgres_container) -> DbInfo:
    """면접 DB. 계정은 컨테이너의 관리자다."""
    info = DbInfo(
        host=postgres_container.get_container_host_ip(),
        port=int(postgres_container.get_exposed_port(5432)),
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
    )
    apply_flyway(info.conninfo)
    return info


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
    info = create_worker_db("ai_interview_worker_test")
    code, output = run_alembic(
        tmp_path_factory.mktemp("alembic"), info.env("WORKER_"), "upgrade", "head"
    )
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
async def pool(postgres: DbInfo) -> AsyncIterator[AsyncConnectionPool]:
    """면접 DB 풀. 앱과 같은 `create_pool`(configure에서 pgvector 등록)로 만든다."""
    pool = create_pool(postgres.settings())
    await pool.open(wait=True, timeout=10)
    try:
        yield pool
    finally:
        await pool.close()


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def worker_pool(postgres: DbInfo, worker_db: DbInfo) -> AsyncIterator[AsyncConnectionPool]:
    """Worker DB 풀. 앱처럼 설정 하나(`DB_*` + `WORKER_DB_*`)에서 만든다."""
    pool = create_pool(postgres.settings(**worker_db.as_worker_db()).for_worker_db())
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

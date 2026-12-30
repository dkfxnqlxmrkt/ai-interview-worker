"""통합 테스트 공용 fixture.

- 세션 범위로 `pgvector/pgvector:pg17` 컨테이너 1개를 띄우고 backend Flyway SQL
  (`../ai-interview-backend/src/main/resources/db/migration/V*.sql`)을 버전 번호 순으로 적용한다.
  이 레포에서 스키마를 따로 정의하지 않는다.
- 컨테이너는 이 테스트 세션 전용이다. 그래도 모듈마다 직군·경력 조합을 나눠 써서 서로의
  데이터에 의존하지 않게 한다. (조합 배정은 아래 COMBO_* 상수)
- Docker나 backend 레포가 없으면 사유를 남기고 건너뛴다.
"""

import itertools
import re
from collections.abc import AsyncIterator, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import psycopg
import pytest
import pytest_asyncio
from psycopg_pool import AsyncConnectionPool

from app.core.config import Settings
from app.core.enums import Experience, Occupation
from app.db.pool import create_pool

POSTGRES_IMAGE = "pgvector/pgvector:pg17"
DB_NAME = "ai_interview_test"
DB_USER = "worker_test"
DB_PASSWORD = "worker_test_pw"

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


@pytest.fixture(scope="session")
def postgres() -> Iterator[DbInfo]:
    if not MIGRATION_DIR.is_dir():
        pytest.skip(f"backend Flyway 마이그레이션 디렉터리가 없다: {MIGRATION_DIR}")
    files = migration_files()
    if not files:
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
        info = DbInfo(
            host=container.get_container_host_ip(),
            port=int(container.get_exposed_port(5432)),
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD,
        )
        with psycopg.connect(info.conninfo, autocommit=True) as conn:
            for path in files:
                # 파라미터 없는 execute는 simple query 프로토콜이라 여러 문장을 한 번에 실행한다.
                conn.execute(path.read_text(encoding="utf-8"))
        yield info


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def kafka_bootstrap() -> AsyncIterator[str]:
    """Kafka 통합 테스트 모듈이 함께 쓰는 브로커(세션 범위). 토픽 6개를 3파티션으로 만든다.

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
    """앱과 같은 `create_pool`(configure에서 pgvector 등록)로 만든 풀."""
    pool = create_pool(postgres.settings())
    await pool.open(wait=True, timeout=10)
    try:
        yield pool
    finally:
        await pool.close()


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
    """interview_knowledge에 행을 넣고 idx 목록을 입력 순서대로 돌려준다.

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

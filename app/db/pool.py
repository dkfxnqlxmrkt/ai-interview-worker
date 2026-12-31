"""PostgreSQL 비동기 커넥션 풀 (psycopg3). 면접 DB용 하나를 열고, `WORKER_DB_NAME`이 있으면
Worker DB용을 하나 더 연다(`create_pool(settings.for_worker_db())`).

- `create_pool`은 열지 않은 풀을 만든다. lifespan에서 `await pool.open()` / `await pool.close()`.
- 새 커넥션마다 pgvector 타입을 등록한다(`vector` ↔ numpy 배열).
- DB 장애가 15초 응답 한도를 넘기지 않게 한다: 풀에서 커넥션을 얻는 대기는
  `db_pool_timeout_seconds`(초과 시 `PoolTimeout`), 문장 실행은 서버 측
  `statement_timeout = db_statement_timeout_ms`(conninfo `options`로 접속 시 설정, 초과 시
  `QueryCanceled`).
- 접속 정보(비밀번호 포함)는 로그에 남기지 않는다.
"""

import logging

from pgvector.psycopg import register_vector_async
from psycopg import AsyncConnection
from psycopg.conninfo import make_conninfo
from psycopg_pool import AsyncConnectionPool

from app.core.config import Settings

logger = logging.getLogger(__name__)

POOL_NAME = "ai-worker"


async def _configure(conn: AsyncConnection) -> None:
    await register_vector_async(conn)


def build_conninfo(settings: Settings) -> str:
    """값에 공백·따옴표가 있어도 안전하게 이스케이프한 conninfo 문자열."""
    return make_conninfo(
        host=settings.db_host,
        port=settings.db_port,
        dbname=settings.db_name,
        user=settings.db_user,
        password=settings.db_password.get_secret_value(),
        options=f"-c statement_timeout={settings.db_statement_timeout_ms}",
    )


def create_pool(settings: Settings) -> AsyncConnectionPool:
    """열지 않은 풀을 반환한다. 호출부(lifespan)가 open/close를 책임진다."""
    pool = AsyncConnectionPool(
        conninfo=build_conninfo(settings),
        min_size=settings.db_pool_min_size,
        max_size=settings.db_pool_max_size,
        timeout=settings.db_pool_timeout_seconds,
        open=False,
        configure=_configure,
        name=POOL_NAME,
    )
    logger.info(
        "db pool created",
        extra={
            "dbHost": settings.db_host,
            "dbPort": settings.db_port,
            "dbName": settings.db_name,
            "poolMinSize": settings.db_pool_min_size,
            "poolMaxSize": settings.db_pool_max_size,
            "poolTimeoutSeconds": settings.db_pool_timeout_seconds,
            "statementTimeoutMs": settings.db_statement_timeout_ms,
        },
    )
    return pool

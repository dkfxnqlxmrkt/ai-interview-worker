"""Alembic 실행 환경. AI Worker 전용 DB(`WORKER_DB_*`)에만 접속한다 (AIS-105).

- `WORKER_DB_NAME`이 없으면 거부한다. 면접 DB(스키마 원본은 backend Flyway)에 실수로 돌지 않게 한다.
- 접속·잠금·마이그레이션을 한 트랜잭션으로 묶는다. 동시에 실행하면 먼저 잠근 쪽이 끝난 뒤 나머지가
  최신 버전을 읽고 할 일 없이 끝난다. 중간에 실패하면 모두 롤백된다.
- 앱에서는 설정·로깅만 가져온다(임베딩 모델·torch를 불러오지 않는다).
"""

from alembic import context
from alembic.util import CommandError
from sqlalchemy import URL, NullPool, create_engine, text

from app.core.config import Settings
from app.core.logging import configure_logging

# bigint 키 하나를 쓰는 잠금이라 LLM 게이트의 (int, int) 잠금과 키 공간이 다르다. "ALEMBIC"
MIGRATION_LOCK_KEY = 0x414C454D424943
CONNECT_TIMEOUT_SECONDS = 10


def run_migrations() -> None:
    settings = Settings()
    configure_logging(settings)
    if settings.worker_db_name is None:
        raise CommandError("WORKER_DB_NAME이 없다. 마이그레이션은 AI Worker 전용 DB에만 실행한다")
    if context.is_offline_mode():
        raise CommandError("--sql(오프라인) 모드는 지원하지 않는다")

    db = settings.for_worker_db()
    url = URL.create(
        "postgresql+psycopg",
        username=db.db_user,
        password=db.db_password.get_secret_value(),
        host=db.db_host,
        port=db.db_port,
        database=db.db_name,
    )
    engine = create_engine(
        url, poolclass=NullPool, connect_args={"connect_timeout": CONNECT_TIMEOUT_SECONDS}
    )
    with engine.begin() as connection:
        # 트랜잭션이 끝나면 풀린다. 버전은 잠금을 얻은 뒤에 읽는다
        connection.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": MIGRATION_LOCK_KEY})
        context.configure(connection=connection, target_metadata=None)
        context.run_migrations()


run_migrations()

"""create_pool: 열지 않은 풀을 만들고 접속 정보를 안전하게 이스케이프한다."""

import logging

import pytest
from psycopg.conninfo import conninfo_to_dict
from pydantic import SecretStr

from app.core.config import Settings
from app.db.pool import build_conninfo, create_pool


def _settings() -> Settings:
    return Settings(
        worker_db_password=SecretStr("p@ss word'x"), db_pool_min_size=1, db_pool_max_size=3
    )


def test_build_conninfo_escapes_password() -> None:
    parsed = conninfo_to_dict(build_conninfo(_settings()))
    assert parsed["password"] == "p@ss word'x"
    assert (parsed["dbname"], parsed["user"]) == ("ai_interview_worker", "ai_interview_worker")


async def test_create_pool_is_not_opened_and_does_not_log_password(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.DEBUG):
        pool = create_pool(_settings())
    assert pool.closed
    assert pool.min_size == 1 and pool.max_size == 3
    assert "p@ss" not in caplog.text
    for record in caplog.records:
        assert "p@ss" not in str(record.__dict__)


def test_build_conninfo_sets_statement_timeout() -> None:
    settings = Settings(worker_db_password=SecretStr("pw"), db_statement_timeout_ms=1234)
    parsed = conninfo_to_dict(build_conninfo(settings))
    assert parsed["options"] == "-c statement_timeout=1234"


def test_build_conninfo_uses_default_statement_timeout() -> None:
    parsed = conninfo_to_dict(build_conninfo(_settings()))
    assert parsed["options"] == "-c statement_timeout=2000"


async def test_create_pool_uses_pool_timeout() -> None:
    settings = Settings(worker_db_password=SecretStr("pw"), db_pool_timeout_seconds=1.5)
    pool = create_pool(settings)
    assert pool.timeout == 1.5
    assert conninfo_to_dict(pool.conninfo)["options"] == "-c statement_timeout=2000"


async def test_create_pool_default_timeout_is_short() -> None:
    assert create_pool(_settings()).timeout == 3.0

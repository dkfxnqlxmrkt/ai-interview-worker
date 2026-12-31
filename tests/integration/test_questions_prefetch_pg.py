"""AIS-51 대체 본질문 추측 실행: DB 조회 중 취소돼도 커넥션이 풀로 돌아오는지 실제 풀로 확인한다.

꼬리질문이 성공하면 `QuestionService`가 진행 중인 후보 조회 Task를 취소한다. 조회가 커넥션을 잡고
쿼리를 실행하는 도중이어도 풀이 고갈되지 않고 다음 조회가 바로 되는지 본다.
"""

import asyncio
import logging
import time

import pytest

pytestmark = pytest.mark.integration


async def _hold_connection(pool, started: asyncio.Event) -> None:
    async with pool.connection() as conn:
        started.set()
        await conn.execute("SELECT pg_sleep(10)")


async def test_cancel_during_query_returns_connection_to_pool(worker_pool, caplog):
    pool = worker_pool  # 후보 조회가 쓰는 풀
    caplog.set_level(logging.WARNING, logger="psycopg")
    max_size = pool.max_size
    for _ in range(max_size + 2):  # 풀 크기보다 많이 취소해도 고갈되지 않는다
        started = asyncio.Event()
        task = asyncio.create_task(_hold_connection(pool, started))
        await started.wait()
        await asyncio.sleep(0.05)  # 쿼리 실행 중
        cancelled_at = time.perf_counter()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        # 서버에 취소를 보내고 정리하는 시간이 QuestionService의 정리 대기(1s)보다 짧다
        assert time.perf_counter() - cancelled_at < 1.0

    async with asyncio.timeout(3):
        async with pool.connection() as conn:
            cur = await conn.execute("SELECT 1")
            assert (await cur.fetchone())[0] == 1
    stats = pool.get_stats()
    assert stats.get("requests_waiting", 0) == 0
    # 풀 반환 시 경고(ACTIVE 상태 커넥션 폐기 등)가 없다
    assert [r.getMessage() for r in caplog.records if r.name.startswith("psycopg")] == []

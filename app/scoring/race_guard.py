"""레이스 가드 대기 (contracts.md 2장 정합성 정책 3).

interview.completed가 마지막 answer.submitted보다 먼저 처리될 수 있으므로,
PENDING·ANALYZING 문항이 남아 있으면 정해진 간격으로 다시 읽으며 최대 대기 시간까지 기다린다.
시계·sleep을 주입받아 테스트에서 실제로 기다리지 않는다.
"""

import asyncio
import time
from collections.abc import Awaitable, Callable

from app.db.interview_repository import QaLogRow
from app.scoring.policy import waiting_items

Clock = Callable[[], float]
Sleep = Callable[[float], Awaitable[None]]


async def wait_for_pending(
    fetch: Callable[[], Awaitable[list[QaLogRow]]],
    *,
    wait_seconds: float,
    poll_seconds: float,
    clock: Clock = time.monotonic,
    sleep: Sleep = asyncio.sleep,
) -> list[QaLogRow]:
    """대기할 문항이 없어지거나 wait_seconds가 지나면 마지막으로 읽은 문항 목록을 돌려준다."""
    deadline = clock() + wait_seconds
    items = await fetch()
    while waiting_items(items):
        remaining = deadline - clock()
        if remaining <= 0:
            break
        await sleep(min(poll_seconds, remaining))
        items = await fetch()
    return items

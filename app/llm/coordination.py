"""LLM 우선순위 게이트의 조율 계층 (AIS-64).

`PriorityLLMAdapter`(app/llm/priority.py)는 "언제 부르고 언제 선점할지"를 정하고, 그 판단에 필요한
공유 상태(실행 자리, 다른 프로세스의 꼬리질문, 세션 진행)는 `GateCoordinator`를 통해 얻는다.
질문·채점 코드는 이 계층을 모른다.

- `LocalCoordinator`: 프로세스 하나 안에서만 조율한다(`LLM_PROVIDER=fake`, 단위 테스트).
- `PgCoordinator`(app/llm/pg_coordination.py): PostgreSQL로 전체 Pod를 조율한다.
"""

import asyncio
import time
from collections.abc import Awaitable, Callable
from enum import StrEnum
from typing import Any, Protocol

Clock = Callable[[], float]
Sleep = Callable[[float], Awaitable[Any]]
Release = Callable[[], None]
TokenCallback = Callable[[str], None]


class SessionWaitResult(StrEnum):
    SERVED = "SERVED"  # 답변한 문항 다음 질문(nextStep > answered_step)의 응답이 끝났다
    FINISHED = "FINISHED"  # 면접 종료(interview.completed 또는 DB 세션 상태)가 확인됐다
    TIMEOUT = "TIMEOUT"  # 상한까지 둘 다 없었다
    DISABLED = "DISABLED"  # 상한이 0(fake provider 등) — 기다리지 않는다


class GateCoordinator(Protocol):
    def attach(self, on_started: TokenCallback, on_finished: TokenCallback) -> None:
        """다른 프로세스의 꼬리질문 시작·종료를 받을 콜백. 인자는 꼬리질문 1건의 토큰이다."""
        ...

    async def start(self) -> None:
        """조율을 시작한다. 연결 실패로 예외를 던지거나 기다리지 않는다."""
        ...

    async def acquire_slot(self, wait_seconds: float | None) -> Release | None:
        """background 실행 자리를 얻는다. `wait_seconds`초 안에 못 얻으면 None(None이면 무제한).

        `wait_seconds`가 0 이하여도 한 번은 시도한다. 돌려준 함수를 정확히 한 번 불러 반납한다.
        """
        ...

    def interactive_started(self) -> str:
        """이 프로세스의 꼬리질문 시작을 알린다. 기다리지 않는다. 종료 때 쓸 토큰을 돌려준다."""
        ...

    def interactive_finished(self, token: str) -> None: ...

    async def session_released(
        self, session_id: int, answered_step: int
    ) -> SessionWaitResult | None:
        """공유 저장소 기준으로 세션 대기가 풀렸으면 SERVED·FINISHED, 아니거나 모르면 None."""
        ...

    async def aclose(self) -> None: ...


class LocalCoordinator:
    """프로세스 안에서만 조율한다. 자리는 FIFO 세마포어다."""

    def __init__(
        self, concurrency: int, *, clock: Clock = time.monotonic, sleep: Sleep = asyncio.sleep
    ) -> None:
        if concurrency < 1:
            raise ValueError("background_concurrency는 1 이상이어야 한다")
        self.concurrency = concurrency
        self._semaphore = asyncio.Semaphore(concurrency)
        self._clock = clock
        self._sleep = sleep

    def attach(self, on_started: TokenCallback, on_finished: TokenCallback) -> None:
        return None

    async def start(self) -> None:
        return None

    async def acquire_slot(self, wait_seconds: float | None) -> Release | None:
        semaphore = self._semaphore
        if wait_seconds is None or not semaphore.locked():
            await semaphore.acquire()
            return semaphore.release
        if wait_seconds <= 0:
            return None
        acquire = asyncio.ensure_future(semaphore.acquire())
        sleeper = asyncio.ensure_future(self._sleep(wait_seconds))
        try:
            await asyncio.wait({acquire, sleeper}, return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError:
            self._abandon(acquire)
            raise
        finally:
            sleeper.cancel()
        if acquire.done():
            return semaphore.release
        self._abandon(acquire)
        return None

    def _abandon(self, acquire: asyncio.Future[bool]) -> None:
        """대기를 그만둔다. 취소와 획득이 겹쳐 이미 얻었으면 반납한다."""
        acquire.add_done_callback(lambda f: None if f.cancelled() else self._semaphore.release())
        acquire.cancel()

    def interactive_started(self) -> str:
        return ""

    def interactive_finished(self, token: str) -> None:
        return None

    async def session_released(
        self, session_id: int, answered_step: int
    ) -> SessionWaitResult | None:
        return None

    async def aclose(self) -> None:
        return None

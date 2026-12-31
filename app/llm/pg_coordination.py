"""PostgreSQL로 LLM 게이트를 전체 Pod에 공유한다 (AIS-64). 테이블·DDL은 쓰지 않는다.

연결은 Worker DB(`WORKER_DB_*`, 없으면 `DB_*`)에 맺는다. 세션 상태(`PgInterviewRepository`)만
면접 DB 풀로 읽는다.

연결(Pod당 2개, 일반 풀과 별개. 채점·꼬리질문이 풀을 나눠 쓰지 않게):
- command: advisory lock 획득·반납, `pg_notify` 발행. 세션 잠금이라 이 연결이 끊기면
  PostgreSQL이 잠금을 푼다(Pod 비정상 종료 포함. 네트워크 단절은 keepalive로 약 25초).
- listener: `LISTEN` 전용. `notifies()`가 연결을 계속 점유하므로 command와 나눈다.

실행 자리:
- `pg_try_advisory_lock(LOCK_CLASS, 0..concurrency-1)`을 `POLL_SECONDS`마다 시도한다.
  `pg_advisory_lock`으로 기다리지 않는 이유: 문장이 바로 끝나 statement_timeout에 걸리지 않고,
  연결을 점유하지 않으며, 대기 취소가 서버 쿼리 취소와 얽히지 않는다.
- Pod 안에서는 FIFO 세마포어(`LocalCoordinator`)를 먼저 얻으므로 Pod마다 맨 앞 호출만 경쟁한다.
  Pod끼리는 FIFO가 아니다. 방금 반납한 Pod는 `YIELD_SECONDS`(> POLL_SECONDS) 뒤에 다시 시도해
  기다리던 다른 Pod가 먼저 잡게 한다. 그래도 밀리면 호출부의 대기 상한이 마지막 안전장치다.
- 명령은 별도 Task로 돌린다. 호출부가 취소돼도 결과를 잃지 않고, 잡힌 잠금은 바로 반납한다.

꼬리질문 알림:
- 시작·종료를 `NOTIFY`로 보낸다. 발행은 백그라운드라 꼬리질문은 DB를 기다리지 않는다.
  유실에 대비한 만료는 받는 쪽(`PriorityLLMAdapter`)이 둔다.

연결 장애:
- command가 없으면 Pod 안 세마포어만으로 진행하고 알림은 버린다. 끊길 때 WARNING, 돌아올 때 INFO를
  한 번씩 남기고 `RECONNECT_SECONDS`마다 다시 붙는다. 끊긴 순간 실행 중이던 호출은 그대로
  끝내므로 그동안은 다른 Pod와 겹칠 수 있다.
"""

import asyncio
import contextlib
import json
import logging
import time
import uuid
from collections.abc import Coroutine
from typing import Any

from psycopg import AsyncConnection
from psycopg.conninfo import make_conninfo

from app.core.config import Settings
from app.db.interview_repository import PgInterviewRepository
from app.db.pool import build_conninfo
from app.llm.coordination import (
    LocalCoordinator,
    Release,
    SessionWaitResult,
    TokenCallback,
)

logger = logging.getLogger(__name__)

APPLICATION_NAME = "ai-worker-llm-gate"
LOCK_CLASS = 0x4C4C4D47  # "LLMG". advisory lock 키 (LOCK_CLASS, 자리 번호)
CHANNEL = "ai_worker_llm_gate"

POLL_SECONDS = 0.5
YIELD_SECONDS = 1.0
RECONNECT_SECONDS = 2.0
HEARTBEAT_SECONDS = 10.0
COMMAND_TIMEOUT_SECONDS = 2.0
CONNECT_TIMEOUT_SECONDS = 3

SESSION_IN_PROGRESS = "IN_PROGRESS"


class _Unavailable(Exception):
    """command 연결을 쓸 수 없다."""


def build_gate_conninfo(settings: Settings) -> str:
    """Worker DB 접속 정보 + 끊긴 연결을 양쪽이 빨리 알아채게 하는 keepalive."""
    return make_conninfo(
        build_conninfo(settings.for_worker_db()),
        application_name=APPLICATION_NAME,
        connect_timeout=CONNECT_TIMEOUT_SECONDS,
        keepalives_idle=10,
        keepalives_interval=5,
        keepalives_count=3,
        options=(
            f"-c statement_timeout={settings.db_statement_timeout_ms}"
            " -c tcp_keepalives_idle=10 -c tcp_keepalives_interval=5 -c tcp_keepalives_count=3"
        ),
    )


class PgCoordinator:
    def __init__(
        self, conninfo: str, repository: PgInterviewRepository, *, concurrency: int
    ) -> None:
        self._conninfo = conninfo
        self._repo = repository
        self._local = LocalCoordinator(concurrency)
        self._instance = uuid.uuid4().hex
        self._on_started: TokenCallback = lambda token: None
        self._on_finished: TokenCallback = lambda token: None
        self._command: AsyncConnection | None = None
        self._command_lock = asyncio.Lock()
        self._command_broken = asyncio.Event()
        self._held: set[int] = set()  # command 연결이 잡은 자리 번호
        self._released_at: float | None = None
        self._tasks: set[asyncio.Task[Any]] = set()
        self._down: set[str] = set()  # 끊긴 상태를 한 번만 로그로 남기기 위한 표시
        self.connected = asyncio.Event()  # command 연결 여부
        self.listening = asyncio.Event()  # listener 연결 여부

    def attach(self, on_started: TokenCallback, on_finished: TokenCallback) -> None:
        self._on_started = on_started
        self._on_finished = on_finished

    async def start(self) -> None:
        self._spawn(self._maintain_command())
        self._spawn(self._listen())

    async def aclose(self) -> None:
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.wait(tasks)
        conn, self._command = self._command, None
        if conn is not None:
            await conn.close()  # 남은 잠금도 풀린다

    def _spawn[T](self, coro: Coroutine[Any, Any, T]) -> asyncio.Task[T]:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    # --- 연결 ---

    def _mark_down(self, name: str, exc: BaseException) -> None:
        if name not in self._down:
            self._down.add(name)
            logger.warning(
                "LLM 게이트 공유 연결 끊김, 프로세스 내 게이트로 동작",
                extra={"gateConnection": name, "errorType": type(exc).__name__},
            )

    def _mark_up(self, name: str) -> None:
        self._down.discard(name)
        logger.info("LLM 게이트 공유 연결됨", extra={"gateConnection": name})

    async def _connect(self) -> AsyncConnection:
        return await AsyncConnection.connect(self._conninfo, autocommit=True)

    async def _maintain_command(self) -> None:
        while True:
            if self._command is None:
                try:
                    conn = await self._connect()
                except Exception as exc:  # 예상 밖 오류에도 재연결을 계속한다
                    self._mark_down("command", exc)
                    await asyncio.sleep(RECONNECT_SECONDS)
                    continue
                self._command_broken.clear()
                self._command = conn
                self.connected.set()
                self._mark_up("command")
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._command_broken.wait(), HEARTBEAT_SECONDS)
            with contextlib.suppress(_Unavailable):
                await self._execute("SELECT 1", ())

    async def _execute(self, sql: str, params: tuple[Any, ...]) -> Any:
        """문장 하나를 실행해 첫 열을 돌려준다. 실패·응답 없음이면 연결을 버린다."""
        async with self._command_lock:
            conn = self._command
            if conn is None:
                raise _Unavailable
            try:
                async with asyncio.timeout(COMMAND_TIMEOUT_SECONDS):
                    row = await (await conn.execute(sql, params)).fetchone()
            except Exception as exc:
                self._command = None
                self._held.clear()  # 연결이 닫히면 서버가 잠금을 푼다
                self.connected.clear()
                self._command_broken.set()
                self._mark_down("command", exc)
                await conn.close()
                raise _Unavailable from exc
            return row[0] if row else None

    async def _listen(self) -> None:
        while True:
            conn: AsyncConnection | None = None
            try:
                conn = await self._connect()
                await conn.execute(f"LISTEN {CHANNEL}")
                self._mark_up("listener")
                self.listening.set()
                while True:
                    async for notify in conn.notifies(timeout=HEARTBEAT_SECONDS):
                        self._receive(notify.payload)
                    async with asyncio.timeout(COMMAND_TIMEOUT_SECONDS):
                        await conn.execute("SELECT 1")
            except Exception as exc:  # 예상 밖 오류에도 다시 듣는다
                self._mark_down("listener", exc)
            finally:
                self.listening.clear()
                if conn is not None:
                    await conn.close()
            await asyncio.sleep(RECONNECT_SECONDS)

    # --- 실행 자리 ---

    async def acquire_slot(self, wait_seconds: float | None) -> Release | None:
        limit = None if wait_seconds is None else time.monotonic() + wait_seconds
        release_local = await self._local.acquire_slot(wait_seconds)
        if release_local is None:
            return None
        acquired = False
        try:
            await self._yield_to_other_pods(limit)
            while True:
                try:
                    slot = await self._try_lock()
                except _Unavailable:
                    acquired = True
                    return release_local
                if slot is not None:
                    acquired = True
                    return self._release_function(*slot, release_local)
                remaining = POLL_SECONDS if limit is None else limit - time.monotonic()
                if remaining <= 0:
                    return None
                await asyncio.sleep(min(POLL_SECONDS, remaining))
        finally:
            if not acquired:
                release_local()

    async def _yield_to_other_pods(self, limit: float | None) -> None:
        if self._released_at is None:
            return
        now = time.monotonic()
        resume_at = self._released_at + YIELD_SECONDS
        # 상한 안에 양보할 시간이 없으면 바로 시도한다
        if now < resume_at and (limit is None or resume_at < limit):
            await asyncio.sleep(resume_at - now)

    async def _try_lock(self) -> tuple[AsyncConnection, int] | None:
        """빈 자리가 있으면 (연결, 자리 번호). 연결이 없으면 `_Unavailable`."""
        task = self._spawn(self._try_lock_once())
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            task.add_done_callback(self._unlock_abandoned)
            raise

    async def _try_lock_once(self) -> tuple[AsyncConnection, int] | None:
        for number in range(self._local.concurrency):
            if number in self._held:
                continue  # 같은 연결은 같은 잠금을 다시 얻을 수 있어 직접 거른다
            if await self._execute("SELECT pg_try_advisory_lock(%s, %s)", (LOCK_CLASS, number)):
                conn = self._command  # 방금 문장을 실행한 연결(그 사이 await가 없다)
                if conn is None:
                    raise _Unavailable
                self._held.add(number)
                return conn, number
        return None

    def _unlock_abandoned(self, task: asyncio.Task[tuple[AsyncConnection, int] | None]) -> None:
        if not task.cancelled() and task.exception() is None and (slot := task.result()):
            self._spawn(self._unlock(*slot))

    def _release_function(
        self, conn: AsyncConnection, number: int, release_local: Release
    ) -> Release:
        def release() -> None:
            self._released_at = time.monotonic()
            self._spawn(self._unlock(conn, number))
            release_local()

        return release

    async def _unlock(self, conn: AsyncConnection, number: int) -> None:
        if self._command is not conn:
            return  # 잠금을 잡은 연결이 이미 끊겼다
        with contextlib.suppress(_Unavailable):
            await self._execute("SELECT pg_advisory_unlock(%s, %s)", (LOCK_CLASS, number))
            self._held.discard(number)

    # --- 꼬리질문 알림 ---

    def interactive_started(self) -> str:
        token = uuid.uuid4().hex
        self._spawn(self._publish("start", token))
        return token

    def interactive_finished(self, token: str) -> None:
        self._spawn(self._publish("end", token))

    async def _publish(self, event: str, token: str) -> None:
        payload = json.dumps({"from": self._instance, "event": event, "token": token})
        with contextlib.suppress(_Unavailable):
            await self._execute("SELECT pg_notify(%s, %s)", (CHANNEL, payload))

    def _receive(self, payload: str) -> None:
        try:
            message = json.loads(payload)
            sender, event, token = message["from"], message["event"], message["token"]
        except (ValueError, KeyError, TypeError):
            logger.warning("LLM 게이트 알림 형식 오류")
            return
        if sender == self._instance:
            return
        if event == "start":
            self._on_started(token)
        elif event == "end":
            self._on_finished(token)

    # --- 세션 ---

    async def session_released(
        self, session_id: int, answered_step: int
    ) -> SessionWaitResult | None:
        try:
            progress = await self._repo.get_session_progress(session_id)
        except Exception as exc:
            self._mark_down("session", exc)
            return None
        self._down.discard("session")
        if progress is None:
            return None
        status, last_step = progress
        if last_step is not None and last_step > answered_step:
            return SessionWaitResult.SERVED
        if status != SESSION_IN_PROGRESS:
            return SessionWaitResult.FINISHED
        return None

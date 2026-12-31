"""AIS-64: 여러 게이트 인스턴스(Pod)가 PostgreSQL로 조율하는지 확인한다.

인스턴스마다 Worker DB에 자기 연결 2개를 쓴다.
실제 시계를 쓰므로 대기 설정만 짧게 둔다.
"""

import asyncio
import itertools
import json
import sys
import time
from contextlib import AsyncExitStack

import psycopg
import pytest
import pytest_asyncio

from app.llm.fake import FakeLLMAdapter
from app.llm.pg_coordination import APPLICATION_NAME, PgCoordinator, build_gate_conninfo
from app.llm.priority import PriorityLLMAdapter
from tests.integration.conftest import REPO_ROOT
from tests.unit.test_llm_priority import EVALUATION, FOLLOW_UP

pytestmark = pytest.mark.integration


class SharedOllama:
    """Pod들이 함께 쓰는 LLM. 동시에 실행된 채점 수를 센다."""

    def __init__(self) -> None:
        self.running = self.peak = 0


class SlowLLM(FakeLLMAdapter):
    def __init__(self, shared: SharedOllama, seconds: float) -> None:
        super().__init__()
        self.shared = shared
        self.seconds = seconds
        self.started = 0
        self.cancelled = 0
        self.running = asyncio.Event()
        self.preempted = asyncio.Event()

    async def evaluate_answer(self, request):
        self.started += 1
        self.shared.running += 1
        self.shared.peak = max(self.shared.peak, self.shared.running)
        self.running.set()
        try:
            await asyncio.sleep(self.seconds)
        except asyncio.CancelledError:
            self.cancelled += 1
            self.preempted.set()
            raise
        finally:
            self.shared.running -= 1
            self.running.clear()
        return await super().evaluate_answer(request)


class Pod:
    def __init__(self, conninfo, shared, *, seconds, quiet=0.0):
        self.llm = SlowLLM(shared, seconds)
        self.coordinator = PgCoordinator(conninfo, concurrency=1)
        self.gate = PriorityLLMAdapter(
            self.llm,
            background_concurrency=1,
            background_delay_seconds=0,
            background_quiet_seconds=quiet,
            coordinator=self.coordinator,
        )

    async def ready(self):
        async with asyncio.timeout(10):
            await self.coordinator.connected.wait()
            await self.coordinator.listening.wait()


@pytest_asyncio.fixture
async def pods(worker_db):
    """`await pods(n, seconds=...)`로 Pod n개를 띄운다."""
    conninfo = build_gate_conninfo(worker_db.settings())
    async with AsyncExitStack() as stack:

        async def create(count, **kwargs):
            shared = SharedOllama()
            created = [Pod(conninfo, shared, **kwargs) for _ in range(count)]
            for pod in created:
                stack.push_async_callback(pod.gate.aclose)
                await pod.gate.start()
            for pod in created:
                await pod.ready()
            return created, shared

        yield create


def terminate_gate_connections(conninfo: str, pid: int | None = None) -> int:
    with psycopg.connect(conninfo, autocommit=True) as conn:
        return conn.execute(
            "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity "
            "WHERE application_name = %s AND datname = current_database() "
            "AND (%s::int IS NULL OR pid = %s)",
            (APPLICATION_NAME, pid, pid),
        ).fetchone()[0]


async def test_only_one_evaluation_runs_across_pods(pods):
    created, shared = await pods(3, seconds=0.2)
    async with asyncio.timeout(30):
        await asyncio.gather(*(p.gate.evaluate_answer(EVALUATION) for p in created * 2))
    assert shared.peak == 1
    assert [p.llm.started for p in created] == [2, 2, 2]


async def test_only_one_evaluation_runs_across_processes(worker_db):
    conninfo = build_gate_conninfo(worker_db.settings())
    config = json.dumps({"conninfo": conninfo, "calls": 2}).encode() + b"\n"

    async def run() -> list[list[float]]:
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "tests.integration.gate_process",
            cwd=REPO_ROOT,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
        )
        out, _ = await process.communicate(config)
        assert process.returncode == 0
        return json.loads(out.splitlines()[-1])

    async with asyncio.timeout(60):
        results = await asyncio.gather(*(run() for _ in range(3)))
    intervals = sorted(interval for result in results for interval in result)
    assert len(intervals) == 6
    for (_, ended), (started, _) in itertools.pairwise(intervals):
        assert started >= ended


async def test_pods_take_turns(pods):
    """한 Pod에 일이 계속 있어도 다른 Pod의 호출이 뒤로 밀리지 않는다."""
    (busy, other), _ = await pods(2, seconds=0.2)
    backlog = [asyncio.create_task(busy.gate.evaluate_answer(EVALUATION)) for _ in range(5)]
    await busy.llm.running.wait()
    async with asyncio.timeout(20):
        await other.gate.evaluate_answer(EVALUATION)
        assert busy.llm.started <= 2
        await asyncio.gather(*backlog)


async def test_follow_up_on_other_pod_preempts_evaluation(pods):
    (a, b), _ = await pods(2, seconds=1.0, quiet=0.3)
    scoring = asyncio.create_task(a.gate.evaluate_answer(EVALUATION))
    await a.llm.running.wait()

    follow_up_gate = asyncio.Event()
    fake_follow_up = b.llm.generate_follow_up

    async def slow_follow_up(request):
        await follow_up_gate.wait()
        return await fake_follow_up(request)

    b.llm.generate_follow_up = slow_follow_up
    started = time.monotonic()
    follow_up = asyncio.create_task(b.gate.generate_follow_up(FOLLOW_UP))
    async with asyncio.timeout(5):
        await a.llm.preempted.wait()
    assert time.monotonic() - started < 0.5  # 다른 Pod의 채점이 곧바로 멈춘다
    assert not scoring.done()
    await asyncio.sleep(0.5)
    assert a.llm.started == 1  # 꼬리질문이 끝날 때까지 다시 시작하지 않는다

    follow_up_gate.set()
    await follow_up
    async with asyncio.timeout(10):
        await scoring
    assert (a.llm.started, a.llm.cancelled) == (2, 1)


async def test_lost_lock_connection_lets_other_pod_proceed(pods, worker_db):
    (a, b), _ = await pods(2, seconds=5.0)
    b.llm.seconds = 0.1
    scoring = asyncio.create_task(a.gate.evaluate_answer(EVALUATION))
    await a.llm.running.wait()
    waiting = asyncio.create_task(b.gate.evaluate_answer(EVALUATION))
    await asyncio.sleep(0.7)
    assert b.llm.started == 0

    pid = a.coordinator._command.info.backend_pid
    assert terminate_gate_connections(worker_db.conninfo, pid) == 1
    async with asyncio.timeout(3):
        await waiting
    assert not scoring.done()  # A의 채점은 끊기지 않고 이어진다
    await scoring

    # A는 다시 붙어 잠금을 얻는다
    async with asyncio.timeout(10):
        await a.coordinator.connected.wait()
        a.llm.seconds = 0.1
        await a.gate.evaluate_answer(EVALUATION)


async def test_cancelled_waiter_does_not_leak_lock(pods):
    (a, b), _ = await pods(2, seconds=0.05)
    for delay in (0, 0.001, 0.002, 0.005, 0.02):  # 잠금 문장의 여러 시점에서 취소한다
        task = asyncio.create_task(a.gate.evaluate_answer(EVALUATION))
        await asyncio.sleep(delay)
        task.cancel()
        await asyncio.wait({task})
    async with asyncio.timeout(3):
        await b.gate.evaluate_answer(EVALUATION)


async def test_follow_up_succeeds_when_coordination_connections_drop(pods, worker_db, caplog):
    (a, b), _ = await pods(2, seconds=1.0)
    assert terminate_gate_connections(worker_db.conninfo) >= 4
    started = time.monotonic()
    await b.gate.generate_follow_up(FOLLOW_UP)
    assert time.monotonic() - started < 0.2
    await asyncio.sleep(0.3)  # 양쪽 연결이 끊김을 알아챌 시간

    down = {r.gateConnection for r in caplog.records if "공유 연결 끊김" in r.getMessage()}
    assert "command" in down
    async with asyncio.timeout(20):  # 연결이 돌아오면 다시 공유한다
        await asyncio.gather(a.ready(), b.ready())
    scoring = asyncio.create_task(a.gate.evaluate_answer(EVALUATION))
    await a.llm.running.wait()
    await b.gate.generate_follow_up(FOLLOW_UP)
    await scoring
    assert a.llm.cancelled == 1

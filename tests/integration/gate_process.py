"""별도 프로세스 게이트 1개. test_llm_gate_pg.py가 `python -m`으로 띄운다.

stdin으로 JSON 설정 한 줄을 받아 채점을 `calls`번 실행하고, 실행 구간(time.time())을 출력한다.
"""

import asyncio
import json
import sys
import time

from app.llm.fake import FakeLLMAdapter
from app.llm.pg_coordination import PgCoordinator
from app.llm.priority import PriorityLLMAdapter
from tests.unit.test_llm_priority import EVALUATION


class RecordingLLM(FakeLLMAdapter):
    def __init__(self) -> None:
        super().__init__()
        self.intervals: list[tuple[float, float]] = []

    async def evaluate_answer(self, request):
        started = time.time()
        await asyncio.sleep(0.4)
        self.intervals.append((started, time.time()))
        return await super().evaluate_answer(request)


async def main(config: dict) -> None:
    inner = RecordingLLM()
    coordinator = PgCoordinator(config["conninfo"], None, concurrency=1)
    adapter = PriorityLLMAdapter(
        inner,
        background_concurrency=1,
        background_delay_seconds=0,
        background_quiet_seconds=0,
        coordinator=coordinator,
    )
    await adapter.start()
    await coordinator.connected.wait()
    await asyncio.gather(*(adapter.evaluate_answer(EVALUATION) for _ in range(config["calls"])))
    await adapter.aclose()
    print(json.dumps(inner.intervals))


if __name__ == "__main__":
    asyncio.run(main(json.loads(sys.stdin.readline())))

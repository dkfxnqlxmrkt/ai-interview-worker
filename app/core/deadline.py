"""Kafka 메시지 처리 데드라인 컨텍스트 (AIS-51).

- `MessageProcessor`가 메시지 한 건의 처리 예산 끝(첫 시도 시작 + `budget_seconds`, 단조 시계)을
  바인딩한다. 예산이 무한이면 바인딩하지 않는다(None).
- `PriorityLLMAdapter`는 background 호출을 시작할 때 이 값을 읽는다. `데드라인 - 지금`이 재실행
  비용보다 작으면 꼬리질문 선점을 하지 않는다. 그래서 선점 때문에 처리 예산을 넘기는 일은 없다.
- 시계는 `time.monotonic` 기준이다. 데드라인을 설정하는 쪽과 읽는 쪽이 같은 시계를 써야 한다.
- app/core에 두어 consumers ↔ llm 사이 순환 import가 생기지 않게 한다.
"""

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar

_processing_deadline_var: ContextVar[float | None] = ContextVar("processing_deadline", default=None)


def get_processing_deadline() -> float | None:
    """현재 컨텍스트의 메시지 처리 데드라인(단조 시계). Consumer 밖이면 None."""
    return _processing_deadline_var.get()


@contextmanager
def bind_processing_deadline(deadline: float | None) -> Iterator[None]:
    """처리 데드라인을 바인딩하고 블록이 끝나면 원래 값으로 복원한다."""
    token = _processing_deadline_var.set(deadline)
    try:
        yield
    finally:
        _processing_deadline_var.reset(token)

"""Kafka 메시지 처리 데드라인 컨텍스트 (AIS-51).

- `MessageProcessor`가 메시지 한 건의 처리 예산 끝(첫 시도 시작 + `budget_seconds`, 단조 시계)을
  바인딩한다. 예산이 무한이면 바인딩하지 않는다(None).
- 예약(`Reservation`): 지금 LLM 호출 뒤에 같은 메시지 처리에서 이어질 background 호출의
  타임아웃 합(`seconds`)과 호출 수(`calls`). `ReportService`가 직접 채점 문항마다
  `(뒤에 남은 문항 수) × 채점 타임아웃 + 리포트 타임아웃`·`뒤에 남은 문항 수 + 1`을,
  리포트 생성 때 (0, 0)을 바인딩한다. 바인딩하지 않으면 (0, 0)이다(answer.submitted는 호출 1건).
- `PriorityLLMAdapter`는 background 호출을 시작할 때 두 값을 읽고, 호출마다 시작 전 대기 상한
  (delay + 차례 대기 상한)을 더해 예약 시간을 만든다. `데드라인 - 지금 - 예약 시간`이
  재실행 비용보다 작으면 꼬리질문 선점을 하지 않는다. 그래서 선점 때문에 처리 예산을 넘기는
  일은 없다(선점이 없어도 최악 조건에서 예산을 넘는 경우는 기존 한계로 남는다).
- 시계는 `time.monotonic` 기준이다. 데드라인을 설정하는 쪽과 읽는 쪽이 같은 시계를 써야 한다.
- app/core에 두어 consumers ↔ llm 사이 순환 import가 생기지 않게 한다.
"""

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass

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


@dataclass(frozen=True)
class Reservation:
    """지금 LLM 호출 뒤에 이어질 background 호출들의 예약."""

    seconds: float = 0.0  # 뒤 호출들의 per-call 타임아웃 합(초)
    calls: int = 0  # 뒤 호출 수. 어댑터가 호출당 시작 전 대기 상한을 곱해 더한다


NO_RESERVATION = Reservation()

_reservation_var: ContextVar[Reservation] = ContextVar("reservation", default=NO_RESERVATION)


def get_reservation() -> Reservation:
    """현재 LLM 호출 뒤에 이어질 작업의 예약. 바인딩하지 않았으면 (0, 0)."""
    return _reservation_var.get()


@contextmanager
def bind_reservation(seconds: float, calls: int) -> Iterator[None]:
    """예약을 바인딩하고 블록이 끝나면 원래 값으로 복원한다. 음수는 0으로 본다."""
    token = _reservation_var.set(Reservation(max(0.0, seconds), max(0, calls)))
    try:
        yield
    finally:
        _reservation_var.reset(token)

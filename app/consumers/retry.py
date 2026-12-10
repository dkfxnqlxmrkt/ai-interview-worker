"""재시도 판단 (contracts.md 2장 정합성 정책 4). I/O가 없어 단위 테스트로 바로 검증한다.

- 메시지 처리 재시도: `initial * multiplier^(n-1)` = 1s → 2s → 4s, 최대 `max_retries`회
  (첫 시도 포함 총 `max_retries + 1`번). 소진하면 `<토픽>.dlq`.
- 계약 위반(`InvalidEventError`)은 재시도해도 성공할 수 없으므로 재시도 없이 바로 DLQ.
- 메시지 처리 예산: 첫 시도부터 예산이 지나면 재시도를 멈추고 DLQ(`budget_remaining`).
- Kafka 연결 재시도(Consumer·Producer 기동, DLQ 적재 실패 후 재전달)는 상한이 있는 지수 백오프.
"""

from dataclasses import dataclass

from app.consumers.events import InvalidEventError


@dataclass(frozen=True)
class RetryPolicy:
    initial_seconds: float = 1.0
    multiplier: float = 2.0
    max_retries: int = 3

    def __post_init__(self) -> None:
        if self.initial_seconds < 0 or self.multiplier < 1 or self.max_retries < 0:
            raise ValueError("invalid retry policy")

    def delay(self, retry_number: int) -> float:
        """n번째 재시도(1부터) 전에 기다릴 시간."""
        if retry_number < 1:
            raise ValueError("retry_number starts at 1")
        return self.initial_seconds * self.multiplier ** (retry_number - 1)

    def delays(self) -> list[float]:
        return [self.delay(n) for n in range(1, self.max_retries + 1)]

    def can_retry(self, retries_done: int) -> bool:
        return retries_done < self.max_retries


def is_retryable(exc: BaseException) -> bool:
    """재시도해서 성공할 가능성이 있는 오류인지. 계약 위반만 False."""
    return not isinstance(exc, InvalidEventError)


def should_dead_letter(exc: BaseException, retries_done: int, policy: RetryPolicy) -> bool:
    """이번 실패 뒤 DLQ로 보낼지(True) 다시 시도할지(False)."""
    return not is_retryable(exc) or not policy.can_retry(retries_done)


def capped_backoff(failures: int, *, initial: float = 1.0, maximum: float = 30.0) -> float:
    """연속 실패 n회(1부터) 뒤 기다릴 시간. 1s → 2s → 4s … 최대 maximum."""
    if failures < 1:
        return 0.0
    return min(maximum, initial * 2 ** (failures - 1))


def budget_remaining(budget_seconds: float, started: float, now: float) -> float:
    """메시지 처리 예산 중 남은 시간(초). 음수면 0. 예산이 무한이면 무한."""
    return max(0.0, budget_seconds - (now - started))

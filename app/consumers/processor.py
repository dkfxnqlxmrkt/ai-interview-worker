"""메시지 한 건 처리: traceId 바인딩 → 역직렬화 → 시도·재시도 → (실패 시) DLQ 적재 → DLQ 훅.

결과는 오프셋을 커밋해도 되는지(`Disposition`)로만 돌려준다. 커밋 자체는 호출부가 한다.

- 계약 위반(InvalidEventError): 재시도 없이 DLQ, `X-Retry-Count: 0`
  (처리 중 재시도 n회 뒤에 계약 위반이 드러나면 n).
- 그 밖의 실패: `RetryPolicy`대로 1s → 2s → 4s 블로킹 재시도. 재시도 중 헤더는 바꾸지 않는다.
  소진하면 DLQ, `X-Retry-Count: 3`.
- 처리 예산(`budget_seconds`): 첫 시도 시작부터 예산이 지나면 남은 재시도를 하지 않고 DLQ,
  `X-Retry-Count`는 그때까지 실제로 한 재시도 횟수. 진행 중인 시도도 남은 예산으로
  `asyncio.timeout`을 걸어 취소한다(아래 "취소 안전성"). 다음 재시도 대기가 예산을 넘기면
  기다리지 않고 바로 DLQ.
- DLQ 적재 성공 → ERROR 로그(dlqTopic 포함) → DLQ 훅(사유 전달) → COMMIT.
  훅은 사유를 보고 할 일을 정한다(answer.submitted는 계약 위반이면 아무것도 하지 않는다).
  DLQ 적재 실패 → REDELIVER(오프셋 미커밋, 같은 메시지를 다시 처리).
- DLQ 훅(세션 FAILED·FAILED 발행 등)도 같은 정책으로 재시도한다. 소진하면 ERROR 로그를 남기고
  COMMIT한다 — 원본은 이미 DLQ에 있고, 세션은 Core API 분석 타임아웃이 FAILED로 정리한다.
- 핸들러나 DLQ 훅이 결과 레코드를 돌려주면(scoring.requested·report.requested) 발행이 확인될
  때까지 레코드를 들고 발행만 다시 시도하고(1s부터 최대 30s 간격), 확인된 뒤에 COMMIT한다.
  포기하지 않으며 처리 예산에 넣지 않는다(발행 실패가 FAILED 결과나 LLM 재호출로 이어지지 않는다).
  기다리는 동안에도 poll은 계속된다(runner.py). 종료·리밸런스로 취소되면 커밋하지 않는다.
- 로그에는 답변·LLM 원문·예외 메시지를 넣지 않는다(오류 유형 이름만).

## 취소 안전성 (예산 초과로 시도를 취소할 때)
- DB: 쓰기는 모두 `transaction()` 블록 안이다. 취소되면 psycopg가 서버에 쿼리 취소를 보내고
  블록이 롤백한다. COMMIT 도중 취소돼 실제로는 커밋된 경우에도 결과는 "커밋 후 실패"와 같다
  (processed_events가 남아 재처리 시 DUPLICATE/REPUBLISH, DLQ 훅이 COMPLETED를 다시 알린다).
- 문항: LLM 호출 중 취소되면 claim한 문항이 ANALYZING으로 남는다. ANALYZING은 answer 재처리·
  리포트 워커 모두 다시 claim할 수 있고, answer DLQ 훅은 ANALYZING을 FAILED로 바꾼다.
  리포트 워커의 직접 채점은 취소될 때 문항을 FAILED로 돌려놓아 재전달이 레이스 가드(60s)를
  기다리지 않게 한다(인수할 때 이미 ANALYZING이던 문항과 프로세스 강제 종료는 제외).
- 발행: 브로커 버퍼에 들어간 레코드가 늦게 전송될 수 있으나 eventId가 결정적이라 중복은 걸러진다
  (이메일은 알림 서비스의 processed_events, 화면 알림은 프론트엔드의 SSE id).
- 바깥 취소(리밸런스·종료)는 `asyncio.timeout`이 TimeoutError로 바꾸지 않으므로 그대로 전파된다.
"""

import asyncio
import logging
import math
import time
from collections.abc import Awaitable, Callable
from enum import StrEnum
from typing import Any

from app.consumers.events import HEADER_TRACE_ID, EventEnvelope, InvalidEventError
from app.consumers.handlers import DeadLetterReason, EventHandler
from app.consumers.producer import EventPublisher
from app.consumers.records import (
    IncomingRecord,
    OutgoingRecord,
    build_dlq_record,
    header_value,
    peek_ids,
)
from app.consumers.retry import RetryPolicy, budget_remaining, capped_backoff, should_dead_letter
from app.core.deadline import bind_processing_deadline
from app.core.trace import bind_trace_id, is_valid_trace_id

logger = logging.getLogger(__name__)

Sleep = Callable[[float], Awaitable[None]]
Clock = Callable[[], float]


class Disposition(StrEnum):
    COMMIT = "COMMIT"  # 처리 완료(또는 DLQ 적재 완료). 오프셋을 커밋한다
    REDELIVER = "REDELIVER"  # 오프셋을 커밋하지 않고 같은 메시지를 다시 처리한다


class MessageProcessor:
    def __init__(
        self,
        handler: EventHandler[Any],
        publisher: EventPublisher,
        retry_policy: RetryPolicy,
        *,
        budget_seconds: float = math.inf,
        sleep: Sleep = asyncio.sleep,
        clock: Clock = time.monotonic,
    ) -> None:
        if budget_seconds <= 0:
            raise ValueError("budget_seconds must be positive")
        self._handler = handler
        self._publisher = publisher
        self._policy = retry_policy
        self._budget = budget_seconds
        self._sleep = sleep
        self._clock = clock

    @property
    def topic(self) -> str:
        return self._handler.topic

    @property
    def budget_seconds(self) -> float:
        return self._budget

    async def process(self, record: IncomingRecord) -> Disposition:
        header_trace_id = header_value(record.headers, HEADER_TRACE_ID)
        with bind_trace_id(header_trace_id):
            base_extra = {
                "topic": record.topic,
                "partition": record.partition,
                "offset": record.offset,
            }
            try:
                envelope = self._handler.parse(record.value)
            except InvalidEventError:
                event_id, session_id = peek_ids(record.value)
                extra = {**base_extra, "eventId": event_id, "sessionId": session_id}
                return await self._dead_letter(
                    record, None, 0, InvalidEventError, DeadLetterReason.INVALID_EVENT, extra
                )

            # 헤더 traceId가 없거나 형식 위반이면 본문 traceId로 로그를 잇는다 (4-2 1-1)
            trace_id = header_trace_id if is_valid_trace_id(header_trace_id) else envelope.trace_id
            with bind_trace_id(trace_id):
                extra = {
                    **base_extra,
                    "eventId": str(envelope.event_id),
                    "sessionId": getattr(envelope.payload, "session_id", None),
                }
                return await self._attempt(record, envelope, extra)

    async def _attempt(
        self, record: IncomingRecord, envelope: EventEnvelope[Any], extra: dict
    ) -> Disposition:
        started = self._clock()
        # LLM 선점 판단용 처리 데드라인(app/core/deadline.py). 재시도 전체에 같은 값을 쓴다
        deadline = None if math.isinf(self._budget) else started + self._budget
        with bind_processing_deadline(deadline):
            return await self._attempt_loop(record, envelope, extra, started)

    async def _attempt_loop(
        self, record: IncomingRecord, envelope: EventEnvelope[Any], extra: dict, started: float
    ) -> Disposition:
        retries = 0
        while True:
            remaining = budget_remaining(self._budget, started, self._clock())
            if remaining <= 0:
                return await self._budget_exceeded(record, envelope, retries, None, extra)
            try:
                async with asyncio.timeout(None if math.isinf(remaining) else remaining) as scope:
                    result = await self._handler.handle(envelope)
            except Exception as exc:
                if isinstance(exc, TimeoutError) and scope.expired():
                    # 남은 예산으로 건 시간 제한이 시도를 취소했다
                    return await self._budget_exceeded(record, envelope, retries, exc, extra)
                if should_dead_letter(exc, retries, self._policy):
                    reason = (
                        DeadLetterReason.INVALID_EVENT
                        if isinstance(exc, InvalidEventError)
                        else DeadLetterReason.RETRIES_EXHAUSTED
                    )
                    return await self._dead_letter(
                        record, envelope, retries, type(exc), reason, extra
                    )
                delay = self._policy.delay(retries + 1)
                if budget_remaining(self._budget, started, self._clock()) <= delay:
                    # 기다리고 나면 예산이 남지 않는다 — 지금 DLQ로 보낸다
                    return await self._budget_exceeded(record, envelope, retries, exc, extra)
                retries += 1
                logger.warning(
                    "event processing failed, retrying",
                    extra={
                        **extra,
                        "errorType": type(exc).__name__,
                        "retry": retries,
                        "maxRetries": self._policy.max_retries,
                        "delaySeconds": delay,
                    },
                )
                await self._sleep(delay)
            else:
                return await self._publish_result(result, extra)

    async def _publish_result(self, result: OutgoingRecord | None, extra: dict) -> Disposition:
        """결과 발행이 확인될 때까지 기다린 뒤 COMMIT. 결과가 없으면 바로 COMMIT."""
        if result is None:
            return Disposition.COMMIT
        failures = 0
        while True:
            try:
                await self._publisher.send_without_timeout(result)
            except Exception as exc:
                failures += 1
                delay = capped_backoff(failures)
                logger.error(
                    "result publish failed, retrying",
                    extra={
                        **extra,
                        "targetTopic": result.topic,
                        "errorType": type(exc).__name__,
                        "retry": failures,
                        "delaySeconds": delay,
                    },
                )
                await self._sleep(delay)
            else:
                logger.info("result published", extra={**extra, "targetTopic": result.topic})
                return Disposition.COMMIT

    async def _budget_exceeded(
        self,
        record: IncomingRecord,
        envelope: EventEnvelope[Any],
        retries: int,
        exc: BaseException | None,
        extra: dict,
    ) -> Disposition:
        logger.warning(
            "event processing budget exceeded",
            extra={
                **extra,
                "budgetSeconds": self._budget,
                "retry": retries,
                "errorType": type(exc).__name__ if exc is not None else None,
            },
        )
        error_type = type(exc) if exc is not None else TimeoutError
        return await self._dead_letter(
            record, envelope, retries, error_type, DeadLetterReason.BUDGET_EXCEEDED, extra
        )

    async def _dead_letter(
        self,
        record: IncomingRecord,
        envelope: EventEnvelope[Any] | None,
        retry_count: int,
        error_type: type[BaseException],
        reason: DeadLetterReason,
        extra: dict,
    ) -> Disposition:
        dlq = build_dlq_record(record, retry_count)
        try:
            await self._publisher.send(dlq)
        except Exception as exc:
            # dlqTopic 필드는 적재 성공 로그에만 넣는다(Logstash dlq_error 태그 기준)
            logger.error(
                "dlq publish failed, will redeliver",
                extra={
                    **extra,
                    "targetTopic": dlq.topic,
                    "errorType": error_type.__name__,
                    "publishErrorType": type(exc).__name__,
                },
            )
            return Disposition.REDELIVER

        logger.error(
            "event sent to dlq",
            extra={
                **extra,
                "dlqTopic": dlq.topic,
                "retryCount": retry_count,
                "errorType": error_type.__name__,
                "reason": reason.value,
            },
        )
        if envelope is None:
            # 파싱할 수 없는 메시지는 훅이 없다(세션은 Core API 분석 타임아웃이 정리한다)
            return Disposition.COMMIT
        result = await self._run_dead_letter_hook(envelope, reason, extra)
        return await self._publish_result(result, extra)

    async def _run_dead_letter_hook(
        self, envelope: EventEnvelope[Any], reason: DeadLetterReason, extra: dict
    ) -> OutgoingRecord | None:
        retries = 0
        while True:
            try:
                return await self._handler.on_dead_letter(envelope, reason)
            except Exception as exc:
                if not self._policy.can_retry(retries):
                    logger.error(
                        "dead letter hook failed",
                        extra={**extra, "errorType": type(exc).__name__, "retry": retries},
                    )
                    return None
                retries += 1
                delay = self._policy.delay(retries)
                logger.warning(
                    "dead letter hook failed, retrying",
                    extra={
                        **extra,
                        "errorType": type(exc).__name__,
                        "retry": retries,
                        "delaySeconds": delay,
                    },
                )
                await self._sleep(delay)

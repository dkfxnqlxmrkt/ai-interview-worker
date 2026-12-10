"""Consumer 실행 루프: 파티션 pause/resume, 수동 오프셋 커밋, 리밸런스, 재연결.

## poll 간격(`max.poll.interval.ms`) 대책
리포트 처리는 레이스 가드 대기·문항 직접 채점·리포트 LLM에 재시도(1+2+4초 + 매 시도 LLM)까지
더하면 수 분 이상 걸릴 수 있다. 처리 중 poll을 멈추면 그룹에서 빠지므로:
1. `getmany`로 받은 파티션 묶음마다 그 파티션을 `pause`하고 처리 태스크를 띄운다.
2. 메인 루프는 처리와 상관없이 `getmany(timeout_ms=poll_timeout_ms)`를 계속 부른다.
   aiokafka는 `getmany` 호출 사이 간격(fetcher idle time)으로 poll 간격을 판단하므로
   처리 시간이 길어도 그룹에서 빠지지 않는다. pause된 파티션의 레코드는 돌려주지 않는다.
3. 태스크가 끝나면 `resume`. 한 파티션에는 태스크가 최대 하나라 파티션 안의 순서(키 sessionId)는
   유지되고, 파티션끼리는 병렬로 처리된다(파티션 3개 → 토픽당 동시 처리 최대 3건).

## 오프셋
- 자동 커밋을 끈다. 메시지마다 처리(발행 포함) 또는 DLQ 적재가 끝난 뒤 `{tp: offset + 1}` 커밋.
- `REDELIVER`(DLQ 적재 실패)면 커밋하지 않고 그 오프셋으로 `seek` → 묶음의 나머지는 버리고,
  백오프 뒤 `resume`하면 같은 메시지부터 다시 받는다.

## 리밸런스 (eager)
- 할당 해제된 파티션의 처리 태스크는 즉시 취소하고 결과를 커밋하지 않는다.
  새 소유자가 같은 메시지를 다시 받으며, 멱등성(processed_events)·REPUBLISH 경로가 처리한다.
  (DB 트랜잭션은 취소 시 롤백, 커밋 후 발행 전 취소면 재전달 때 발행만 다시 한다)
- 태스크는 커밋 전에 자기가 아직 그 파티션의 소유자인지 확인한다.

## 재연결
Consumer 기동·poll 실패는 ERROR 로그 후 상한 있는 지수 백오프로 Consumer를 새로 만든다.
"""

import asyncio
import contextlib
import logging
from collections.abc import Awaitable, Callable, Iterable, Sequence
from typing import Any, Protocol

from aiokafka import AIOKafkaConsumer, ConsumerRebalanceListener, TopicPartition
from aiokafka.errors import CommitFailedError, IllegalStateError, KafkaError

from app.consumers.processor import Disposition, MessageProcessor
from app.consumers.records import IncomingRecord
from app.consumers.retry import capped_backoff
from app.core.config import Settings

logger = logging.getLogger(__name__)

Sleep = Callable[[float], Awaitable[None]]

CLIENT_ID = "ai-worker"
DEFAULT_POLL_TIMEOUT_MS = 1000
DEFAULT_REVOKE_WAIT_SECONDS = 10.0
DEFAULT_STOP_TIMEOUT_SECONDS = 10.0
RECONNECT_INITIAL_SECONDS = 1.0
RECONNECT_MAX_SECONDS = 30.0


class KafkaConsumerLike(Protocol):
    def subscribe(self, topics: Sequence[str] = (), *, listener: Any = None) -> None: ...

    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    async def getmany(
        self, *partitions: TopicPartition, timeout_ms: int = 0, max_records: int | None = None
    ) -> dict[TopicPartition, list[Any]]: ...

    def pause(self, *partitions: TopicPartition) -> None: ...

    def resume(self, *partitions: TopicPartition) -> None: ...

    def seek(self, partition: TopicPartition, offset: int) -> None: ...

    async def commit(self, offsets: dict[TopicPartition, int] | None = None) -> None: ...


def create_consumer(settings: Settings, group_id: str) -> AIOKafkaConsumer:
    """토픽은 `subscribe`로 넘긴다. 값·키는 bytes 그대로(역직렬화는 핸들러가 한다)."""
    return AIOKafkaConsumer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=group_id,
        client_id=CLIENT_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_interval_ms=settings.kafka_max_poll_interval_ms,
    )


class _Listener(ConsumerRebalanceListener):
    def __init__(self, loop: "PartitionedConsumerLoop") -> None:
        self._loop = loop

    async def on_partitions_revoked(self, revoked: Iterable[TopicPartition]) -> None:
        await self._loop.on_partitions_revoked(revoked)

    async def on_partitions_assigned(self, assigned: Iterable[TopicPartition]) -> None:
        self._loop.on_partitions_assigned(assigned)


def _tp_list(tps: Iterable[TopicPartition]) -> list[str]:
    return sorted(f"{tp.topic}-{tp.partition}" for tp in tps)


class PartitionedConsumerLoop:
    """Consumer 인스턴스 하나의 poll 루프. Consumer를 다시 만들면 루프도 새로 만든다."""

    def __init__(
        self,
        consumer: KafkaConsumerLike,
        processor: MessageProcessor,
        *,
        poll_timeout_ms: int = DEFAULT_POLL_TIMEOUT_MS,
        revoke_wait_seconds: float = DEFAULT_REVOKE_WAIT_SECONDS,
        sleep: Sleep = asyncio.sleep,
    ) -> None:
        self._consumer = consumer
        self._processor = processor
        self._poll_timeout_ms = poll_timeout_ms
        self._revoke_wait = revoke_wait_seconds
        self._sleep = sleep
        self._inflight: dict[TopicPartition, asyncio.Task[None]] = {}
        self._redeliver_failures: dict[TopicPartition, int] = {}
        self._fatal: BaseException | None = None
        self.listener = _Listener(self)

    @property
    def inflight_partitions(self) -> set[TopicPartition]:
        return set(self._inflight)

    async def run(self) -> None:
        """취소되거나 처리 태스크에 예상 밖 오류가 날 때까지 poll한다."""
        while True:
            self._raise_if_failed()
            batches = await self._consumer.getmany(timeout_ms=self._poll_timeout_ms)
            self.dispatch(batches)

    def dispatch(self, batches: dict[TopicPartition, list[IncomingRecord]]) -> None:
        for tp, records in batches.items():
            if not records:
                continue
            if tp in self._inflight:
                # pause 중에는 오지 않아야 한다. 오면 버리지 않고 다시 받도록 되감는다.
                logger.warning(
                    "records received for busy partition, rewinding",
                    extra={"topic": tp.topic, "partition": tp.partition},
                )
                self._consumer.seek(tp, records[0].offset)
                continue
            self._consumer.pause(tp)
            task = asyncio.create_task(
                self._process_batch(tp, records), name=f"consume-{tp.topic}-{tp.partition}"
            )
            self._inflight[tp] = task
            task.add_done_callback(self._on_task_done)

    def _on_task_done(self, task: asyncio.Task[None]) -> None:
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None and self._fatal is None:
            self._fatal = exc

    def _raise_if_failed(self) -> None:
        if self._fatal is not None:
            exc, self._fatal = self._fatal, None
            raise exc

    def _owns(self, tp: TopicPartition, task: asyncio.Task[Any] | None) -> bool:
        return task is not None and self._inflight.get(tp) is task

    async def _process_batch(self, tp: TopicPartition, records: list[IncomingRecord]) -> None:
        task = asyncio.current_task()
        try:
            for record in records:
                disposition = await self._processor.process(record)
                if not self._owns(tp, task):
                    logger.info(
                        "partition revoked during processing, offset not committed",
                        extra={"topic": tp.topic, "partition": tp.partition},
                    )
                    return
                if disposition is Disposition.REDELIVER:
                    await self._redeliver(tp, record)
                    return
                self._redeliver_failures.pop(tp, None)
                if not await self._commit(tp, record, task):
                    return
        finally:
            if self._owns(tp, task):
                del self._inflight[tp]
                with contextlib.suppress(KafkaError):  # 이미 할당 해제됐으면 무시
                    self._consumer.resume(tp)

    async def _redeliver(self, tp: TopicPartition, record: IncomingRecord) -> None:
        failures = self._redeliver_failures.get(tp, 0) + 1
        self._redeliver_failures[tp] = failures
        delay = capped_backoff(
            failures, initial=RECONNECT_INITIAL_SECONDS, maximum=RECONNECT_MAX_SECONDS
        )
        # 묶음의 나머지는 버리고 이 메시지부터 다시 받는다(파티션은 아직 pause 상태)
        self._consumer.seek(tp, record.offset)
        logger.warning(
            "message will be redelivered",
            extra={
                "topic": tp.topic,
                "partition": tp.partition,
                "offset": record.offset,
                "delaySeconds": delay,
            },
        )
        await self._sleep(delay)

    async def _commit(
        self, tp: TopicPartition, record: IncomingRecord, task: asyncio.Task[Any] | None
    ) -> bool:
        """커밋했거나 계속 진행해도 되면 True, 파티션 소유권을 잃었으면 False."""
        try:
            await self._consumer.commit({tp: record.offset + 1})
        except (CommitFailedError, IllegalStateError) as exc:
            logger.warning(
                "offset commit rejected, partition lost",
                extra={
                    "topic": tp.topic,
                    "partition": tp.partition,
                    "offset": record.offset,
                    "errorType": type(exc).__name__,
                },
            )
            return False
        except KafkaError as exc:
            # 처리는 끝났다. 다음 커밋이 이 오프셋을 덮고, 못 덮으면 재전달돼 멱등성으로 건너뛴다.
            logger.warning(
                "offset commit failed",
                extra={
                    "topic": tp.topic,
                    "partition": tp.partition,
                    "offset": record.offset,
                    "errorType": type(exc).__name__,
                },
            )
            return self._owns(tp, task)
        return True

    async def on_partitions_revoked(self, revoked: Iterable[TopicPartition]) -> None:
        revoked = list(revoked)
        tasks = [self._inflight.pop(tp) for tp in revoked if tp in self._inflight]
        for tp in revoked:
            self._redeliver_failures.pop(tp, None)
        if tasks:
            for task in tasks:
                task.cancel()
            await asyncio.wait(tasks, timeout=self._revoke_wait)
        logger.info(
            "partitions revoked",
            extra={"partitions": _tp_list(revoked), "cancelledTasks": len(tasks)},
        )

    def on_partitions_assigned(self, assigned: Iterable[TopicPartition]) -> None:
        logger.info("partitions assigned", extra={"partitions": _tp_list(assigned)})

    async def shutdown(self) -> None:
        """진행 중 처리를 취소한다. 오프셋은 커밋하지 않는다(재기동 후 재전달)."""
        tasks = list(self._inflight.values())
        self._inflight.clear()
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.wait(tasks, timeout=self._revoke_wait)


class ConsumerWorker:
    """Consumer 하나를 띄우고 실패하면 다시 만든다. `run`은 취소될 때까지 돌아간다."""

    def __init__(
        self,
        *,
        group_id: str,
        consumer_factory: Callable[[], KafkaConsumerLike],
        processor: MessageProcessor,
        poll_timeout_ms: int = DEFAULT_POLL_TIMEOUT_MS,
        sleep: Sleep = asyncio.sleep,
        reconnect_initial_seconds: float = RECONNECT_INITIAL_SECONDS,
        reconnect_max_seconds: float = RECONNECT_MAX_SECONDS,
    ) -> None:
        self._group_id = group_id
        self._factory = consumer_factory
        self._processor = processor
        self._poll_timeout_ms = poll_timeout_ms
        self._sleep = sleep
        self._reconnect_initial = reconnect_initial_seconds
        self._reconnect_max = reconnect_max_seconds
        self.started = asyncio.Event()

    @property
    def topic(self) -> str:
        return self._processor.topic

    async def run(self) -> None:
        failures = 0
        log_extra = {"topic": self.topic, "consumerGroup": self._group_id}
        while True:
            consumer = self._factory()
            loop = PartitionedConsumerLoop(
                consumer,
                self._processor,
                poll_timeout_ms=self._poll_timeout_ms,
                sleep=self._sleep,
            )
            try:
                consumer.subscribe([self.topic], listener=loop.listener)
                await consumer.start()
                logger.info("kafka consumer started", extra=log_extra)
                self.started.set()
                failures = 0
                await loop.run()
            except Exception as exc:
                failures += 1
                delay = capped_backoff(
                    failures, initial=self._reconnect_initial, maximum=self._reconnect_max
                )
                logger.error(
                    "kafka consumer failed, reconnecting",
                    extra={**log_extra, "errorType": type(exc).__name__, "delaySeconds": delay},
                )
            else:  # pragma: no cover - loop.run은 정상 종료하지 않는다
                delay = self._reconnect_initial
            finally:
                self.started.clear()
                await loop.shutdown()
                await _stop_quietly(consumer.stop(), "kafka consumer", log_extra)
            await self._sleep(delay)


async def _stop_quietly(stop: Awaitable[None], what: str, log_extra: dict) -> None:
    try:
        await asyncio.wait_for(stop, timeout=DEFAULT_STOP_TIMEOUT_SECONDS)
    except Exception as exc:
        logger.warning(f"{what} stop failed", extra={**log_extra, "errorType": type(exc).__name__})

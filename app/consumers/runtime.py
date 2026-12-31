"""Kafka 런타임: Producer → 핸들러·프로세서 → Consumer 4개를 백그라운드로 띄우고 정리한다.

- `start()`는 기다리지 않는다. 백그라운드 태스크가 Producer 기동(실패하면 백오프 재시도) 뒤
  Consumer를 띄운다. Kafka 장애가 앱 기동·질문 API(동기 경로)를 막지 않는다.
- `stop()`: Consumer 정지(진행 중 처리는 취소, 오프셋 미커밋) → Producer 정지.
- Consumer Group: `ai-answer-analyzer` ← `answer.submitted`,
  `ai-report-generator` ← `interview.completed`. processed_events에도 같은 이름을 쓴다.
  새 흐름(AIS-106)은 `ai-scoring-worker` ← `scoring.requested`,
  `ai-report-worker` ← `report.requested`. Core API가 켜기 전에는 요청이 오지 않는다.
- Consumer끼리는 독립이다. 토픽이 아직 없는 Consumer만 기동에 실패해 백오프로 재연결하고,
  토픽이 생기면 읽기 시작한다.
"""

import asyncio
import contextlib
import logging
import math
import time
from collections.abc import Callable

from psycopg_pool import AsyncConnectionPool

from app.consumers.handlers import (
    AnswerSubmittedHandler,
    InterviewCompletedHandler,
    ReportRequestedHandler,
    ScoringRequestedHandler,
)
from app.consumers.processor import MessageProcessor, Sleep
from app.consumers.producer import (
    DEFAULT_SEND_TIMEOUT_SECONDS,
    EventPublisher,
    KafkaProducerLike,
    create_producer,
)
from app.consumers.retry import RetryPolicy, capped_backoff
from app.consumers.runner import (
    DEFAULT_POLL_TIMEOUT_MS,
    DEFAULT_STOP_TIMEOUT_SECONDS,
    RECONNECT_INITIAL_SECONDS,
    RECONNECT_MAX_SECONDS,
    ConsumerWorker,
    KafkaConsumerLike,
    create_consumer,
)
from app.core.config import Settings
from app.db.interview_repository import PgInterviewRepository
from app.llm.base import LLMAdapter
from app.llm.priority import SessionGate
from app.rag.base import KnowledgeRepository
from app.scoring.answer_service import AnswerScoringService
from app.scoring.report_service import ReportService
from app.scoring.request_service import RequestService

logger = logging.getLogger(__name__)

# 계약 값(3-3 문서 7장)
SCORING_REQUEST_GROUP = "ai-scoring-worker"
REPORT_REQUEST_GROUP = "ai-report-worker"

ProducerFactory = Callable[[], KafkaProducerLike]
ConsumerFactory = Callable[[str], KafkaConsumerLike]  # group_id → consumer


def retry_policy_from(settings: Settings) -> RetryPolicy:
    return RetryPolicy(
        initial_seconds=settings.kafka_retry_initial_seconds,
        multiplier=settings.kafka_retry_multiplier,
        max_retries=settings.kafka_retry_max_attempts,
    )


class KafkaRuntime:
    def __init__(
        self,
        *,
        answer_service: AnswerScoringService,
        report_service: ReportService,
        request_service: RequestService,
        answer_group: str,
        report_group: str,
        retry_policy: RetryPolicy,
        producer_factory: ProducerFactory,
        message_budget_seconds: float = math.inf,
        consumer_factory: ConsumerFactory,
        poll_timeout_ms: int = DEFAULT_POLL_TIMEOUT_MS,
        send_timeout_seconds: float = DEFAULT_SEND_TIMEOUT_SECONDS,
        reconnect_initial_seconds: float = RECONNECT_INITIAL_SECONDS,
        reconnect_max_seconds: float = RECONNECT_MAX_SECONDS,
        sleep: Sleep = asyncio.sleep,
        retry_sleep: Sleep = asyncio.sleep,
    ) -> None:
        self._answer_service = answer_service
        self._report_service = report_service
        self._request_service = request_service
        self._answer_group = answer_group
        self._report_group = report_group
        self._policy = retry_policy
        self._budget = message_budget_seconds
        self._producer_factory = producer_factory
        self._consumer_factory = consumer_factory
        self._poll_timeout_ms = poll_timeout_ms
        self._send_timeout = send_timeout_seconds
        self._reconnect_initial = reconnect_initial_seconds
        self._reconnect_max = reconnect_max_seconds
        self._sleep = sleep  # 재연결 백오프
        self._retry_sleep = retry_sleep  # 메시지 재시도 백오프
        self._task: asyncio.Task[None] | None = None
        self.workers: list[ConsumerWorker] = []
        self.producer_started = asyncio.Event()

    async def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="kafka-runtime")

    async def stop(self) -> None:
        task, self._task = self._task, None
        if task is None:
            return
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        logger.info("kafka runtime stopped")

    async def wait_until_consuming(self, within_seconds: float) -> None:
        """테스트·진단용: 모든 Consumer가 기동(start 완료)할 때까지 기다린다."""
        deadline = time.monotonic() + within_seconds
        while not self.workers:
            if time.monotonic() >= deadline:
                raise TimeoutError("kafka consumers not created")
            await asyncio.sleep(0.05)
        remaining = max(0.0, deadline - time.monotonic())
        await asyncio.wait_for(
            asyncio.gather(*(worker.started.wait() for worker in self.workers)), remaining
        )

    async def _run(self) -> None:
        producer = await self._start_producer()
        try:
            publisher = EventPublisher(producer, send_timeout_seconds=self._send_timeout)
            self.workers = self._build_workers(publisher)
            async with asyncio.TaskGroup() as group:
                for worker in self.workers:
                    group.create_task(worker.run(), name=f"kafka-consumer-{worker.topic}")
        finally:
            # TaskGroup이 Consumer를 모두 정리한 뒤다. 남은 발행을 보내고 닫는다.
            await _stop_producer(producer)

    async def _start_producer(self) -> KafkaProducerLike:
        failures = 0
        while True:
            producer = self._producer_factory()
            try:
                await producer.start()
            except Exception as exc:
                failures += 1
                delay = capped_backoff(
                    failures, initial=self._reconnect_initial, maximum=self._reconnect_max
                )
                logger.error(
                    "kafka producer start failed, retrying",
                    extra={"errorType": type(exc).__name__, "delaySeconds": delay},
                )
                await _stop_producer(producer)
                await self._sleep(delay)
                continue
            except BaseException:
                await _stop_producer(producer)
                raise
            logger.info("kafka producer started")
            self.producer_started.set()
            return producer

    def _build_workers(self, publisher: EventPublisher) -> list[ConsumerWorker]:
        handlers = [
            (self._answer_group, AnswerSubmittedHandler(self._answer_service)),
            (self._report_group, InterviewCompletedHandler(self._report_service, publisher)),
            (SCORING_REQUEST_GROUP, ScoringRequestedHandler(self._request_service)),
            (REPORT_REQUEST_GROUP, ReportRequestedHandler(self._request_service)),
        ]
        return [
            ConsumerWorker(
                group_id=group_id,
                consumer_factory=lambda group_id=group_id: self._consumer_factory(group_id),
                processor=MessageProcessor(
                    handler,
                    publisher,
                    self._policy,
                    budget_seconds=self._budget,
                    sleep=self._retry_sleep,
                ),
                poll_timeout_ms=self._poll_timeout_ms,
                sleep=self._sleep,
                reconnect_initial_seconds=self._reconnect_initial,
                reconnect_max_seconds=self._reconnect_max,
            )
            for group_id, handler in handlers
        ]


async def _stop_producer(producer: KafkaProducerLike) -> None:
    try:
        await asyncio.wait_for(producer.stop(), timeout=DEFAULT_STOP_TIMEOUT_SECONDS)
    except Exception as exc:
        logger.warning("kafka producer stop failed", extra={"errorType": type(exc).__name__})


def build_kafka_runtime(
    settings: Settings,
    pool: AsyncConnectionPool,
    knowledge: KnowledgeRepository,
    llm: LLMAdapter,
    *,
    producer_factory: ProducerFactory | None = None,
    consumer_factory: ConsumerFactory | None = None,
    poll_timeout_ms: int = DEFAULT_POLL_TIMEOUT_MS,
    session_gate: SessionGate | None = None,
) -> KafkaRuntime:
    """`pool`은 면접 DB, `knowledge`는 채점 때 모범 답안을 읽을 지식 저장소(Worker DB)다.
    `session_gate`는 lifespan이 `llm`과 같은 `PriorityLLMAdapter`를 넘긴다.
    없으면 답변 채점도 세션 대기 없이 기존 delay 경로를 탄다."""
    repository = PgInterviewRepository(pool)
    answer_group = settings.kafka_answer_consumer_group
    report_group = settings.kafka_report_consumer_group
    return KafkaRuntime(
        answer_service=AnswerScoringService(
            repository, knowledge, llm, consumer_group=answer_group, session_gate=session_gate
        ),
        report_service=ReportService(
            repository,
            knowledge,
            llm,
            consumer_group=report_group,
            pending_wait_seconds=settings.report_pending_wait_seconds,
            pending_poll_seconds=settings.report_pending_poll_seconds,
            session_gate=session_gate,
            evaluation_timeout_seconds=settings.llm_evaluation_timeout_seconds,
            report_timeout_seconds=settings.llm_report_timeout_seconds,
        ),
        request_service=RequestService(knowledge, llm, session_gate=session_gate),
        answer_group=answer_group,
        report_group=report_group,
        retry_policy=retry_policy_from(settings),
        message_budget_seconds=settings.kafka_message_budget_seconds,
        producer_factory=producer_factory or (lambda: create_producer(settings)),
        consumer_factory=consumer_factory or (lambda group_id: create_consumer(settings, group_id)),
        poll_timeout_ms=poll_timeout_ms,
    )

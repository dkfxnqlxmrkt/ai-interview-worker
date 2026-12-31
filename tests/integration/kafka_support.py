"""Kafka 통합 테스트 공용 도구: 브로커 컨테이너, 토픽 생성, 메시지 작성·수집, DB 조회.

- 브로커는 `apache/kafka:3.8.0`(KRaft 단일 노드), 자동 토픽 생성은 끈다.
  토픽은 Core API처럼 테스트가 3파티션으로 만든다(Worker가 자동 생성에 기대지 않는지 확인).
- 토픽을 여러 테스트·모듈이 공유하므로 출력은 sessionId·값으로 골라 본다.
"""

import asyncio
import contextlib
import json
import socket
import time
import uuid
from collections.abc import Callable, Iterator, Sequence
from datetime import datetime

import psycopg
from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.partitioner import DefaultPartitioner

from app.consumers.events import KST

KAFKA_IMAGE = "apache/kafka:3.8.0"
PARTITIONS = 3
OLD_TOPICS = [
    "answer.submitted",
    "answer.submitted.dlq",
    "interview.completed",
    "interview.completed.dlq",
    "report.generated",
    "report.generated.dlq",
]
TOPICS = [
    *OLD_TOPICS,
    "scoring.requested",
    "scoring.requested.dlq",
    "scoring.finished",
    "scoring.finished.dlq",
    "report.requested",
    "report.requested.dlq",
    "report.finished",
    "report.finished.dlq",
]
WAIT_SECONDS = 30.0


# --- 브로커 ---------------------------------------------------------------------


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextlib.contextmanager
def kafka_container() -> Iterator[str]:
    """브로커를 띄우고 bootstrap 주소를 돌려준다. 컨텍스트를 벗어나면 컨테이너를 지운다."""
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.wait_strategies import LogMessageWaitStrategy

    # 광고 주소에 호스트 포트를 넣어야 하므로 포트를 먼저 정해 고정 바인딩한다
    port = _free_port()
    container = (
        DockerContainer(KAFKA_IMAGE)
        .with_bind_ports(9092, port)
        .with_env("KAFKA_NODE_ID", "1")
        .with_env("KAFKA_PROCESS_ROLES", "broker,controller")
        .with_env("KAFKA_LISTENERS", "PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093")
        .with_env("KAFKA_ADVERTISED_LISTENERS", f"PLAINTEXT://localhost:{port}")
        .with_env("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
        .with_env(
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT"
        )
        .with_env("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093")
        .with_env("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
        .with_env("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
        .with_env("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
        .with_env("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
        .with_env("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
        .waiting_for(LogMessageWaitStrategy("Kafka Server started").with_startup_timeout(90))
    )
    with container:
        yield f"localhost:{port}"


async def create_topics(bootstrap: str, names: Sequence[str] = TOPICS) -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap)
    await admin.start()
    try:
        await admin.create_topics(
            [NewTopic(name, num_partitions=PARTITIONS, replication_factor=1) for name in names]
        )
    finally:
        await admin.close()


# --- 메시지 -----------------------------------------------------------------------


def envelope(event_type: str, payload: dict, *, event_id: uuid.UUID, trace_id: str) -> bytes:
    return json.dumps(
        {
            "eventId": str(event_id),
            "traceId": trace_id,
            "eventType": event_type,
            "occurredAt": datetime.now(KST).isoformat(timespec="milliseconds"),
            "payload": payload,
        }
    ).encode()


def input_headers(trace_id: str, event_id: uuid.UUID | str) -> list[tuple[str, bytes]]:
    return [
        ("X-Trace-Id", trace_id.encode()),
        ("X-Event-Id", str(event_id).encode()),
        ("X-Retry-Count", b"0"),
    ]


def other_partition(key: bytes) -> int:
    """키 기본 파티션과 다른 파티션. DLQ가 키가 아니라 원본 파티션을 따르는지 보려고 쓴다."""
    default = DefaultPartitioner()(key, list(range(PARTITIONS)), list(range(PARTITIONS)))
    return (default + 1) % PARTITIONS


async def collect(
    bootstrap: str, topic: str, predicate: Callable, *, count: int, linger: float = 0.0
) -> list:
    """topic 전체 파티션을 처음부터 읽어 predicate에 맞는 레코드를 count개 모은다.

    linger초 동안 더 기다려 그 이상 오지 않는지도 확인할 수 있게 한다.
    """
    consumer = AIOKafkaConsumer(
        bootstrap_servers=bootstrap, group_id=None, enable_auto_commit=False
    )
    await consumer.start()
    try:
        tps = [TopicPartition(topic, p) for p in range(PARTITIONS)]
        consumer.assign(tps)
        await consumer.seek_to_beginning(*tps)
        found: list = []
        deadline = time.monotonic() + WAIT_SECONDS
        linger_until: float | None = None
        while time.monotonic() < deadline:
            batches = await consumer.getmany(timeout_ms=200)
            for records in batches.values():
                found.extend(record for record in records if predicate(record))
            if len(found) >= count:
                if linger_until is None:
                    linger_until = time.monotonic() + linger
                if time.monotonic() >= linger_until:
                    break
        return found
    finally:
        await consumer.stop()


def for_session(session_idx: int) -> Callable:
    def predicate(record) -> bool:
        try:
            return json.loads(record.value)["payload"]["sessionId"] == session_idx
        except (ValueError, KeyError, TypeError):
            return False

    return predicate


async def committed_offsets(bootstrap: str, group: str, topic: str) -> dict[int, int]:
    """그룹이 커밋한 오프셋 (파티션 → 오프셋). 커밋이 없으면 빈 dict."""
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap)
    await admin.start()
    try:
        offsets = await admin.list_consumer_group_offsets(group)
    finally:
        await admin.close()
    return {tp.partition: meta.offset for tp, meta in offsets.items() if tp.topic == topic}


# --- DB ----------------------------------------------------------------------------


def query(conninfo: str, sql: str, params: tuple = ()) -> list[tuple]:
    with psycopg.connect(conninfo, autocommit=True) as conn:
        return conn.execute(sql, params).fetchall()


async def wait_db(conninfo: str, sql: str, params: tuple, expected) -> list[tuple]:
    deadline = time.monotonic() + WAIT_SECONDS
    while True:
        rows = query(conninfo, sql, params)
        if rows == expected:
            return rows
        if time.monotonic() >= deadline:
            raise AssertionError(f"DB 상태가 기대와 다르다: {rows} != {expected}")
        await asyncio.sleep(0.1)

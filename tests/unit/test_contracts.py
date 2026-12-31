"""레포 간 계약(backend `src/test/resources/contracts/`) 검증 (AIS-31).

- provider: `/ai/v1/questions/*` 응답·오류 응답, 요청 예시 수용, 발행하는 `report.generated` 본문.
- consumer: backend 예시 이벤트(`answer.submitted`, `interview.completed`)를 worker 파싱이 처리한다.
- 음성 확인: 필수 필드를 빼거나 타입·형식을 바꾼 문서는 검증에 실패한다(검증기가 실제로 동작).

계약 폴더가 없으면 로컬은 건너뛰고 CI는 실패한다(`tests/contracts.py`). 예시 목록으로
parametrize하지 않는다. 폴더가 없을 때 빈 매개변수 집합이 조용히 skip되기 때문이다.
"""

import copy
import json
import uuid
from datetime import datetime
from decimal import Decimal

import pytest
from pydantic import BaseModel

from app.api.schemas import FirstQuestionRequest, NextQuestionRequest, QuestionResponse
from app.consumers.events import (
    AnswerSubmittedPayload,
    EventEnvelope,
    EventType,
    InterviewCompletedPayload,
    InvalidEventError,
    ReportFinishedPayload,
    ReportGeneratedPayload,
    ReportRequestedItem,
    ReportRequestedPayload,
    ScoringFinishedPayload,
    ScoringRequestedPayload,
    parse_envelope,
)
from app.consumers.producer import EventPublisher
from app.db.interview_repository import ReportRow
from app.scoring.report_service import completed_publication, failed_publication
from tests.contracts import (
    WORKER_AREAS,
    assert_contract,
    contract_errors,
    example,
    example_paths,
    load_json,
    require_contracts,
    schema_for_example,
)
from tests.fakes import make_item
from tests.unit.test_api_questions import (
    FIRST_BODY,
    ExplodingService,
    SlowService,
    _default_service,
    _make_app,
    _post,
)

FIRST = "/ai/v1/questions/first"
NEXT = "/ai/v1/questions/next"
FIRST_RESPONSE = "ai-worker/questions-first.response.schema.json"
NEXT_RESPONSE = "ai-worker/questions-next.response.schema.json"
ERROR_RESPONSE = "ai-worker/error.response.schema.json"
REPORT_GENERATED = "events/report.generated.schema.json"
TRACE = "contract-trace-1"


# --- 계약 폴더 자체 -------------------------------------------------------------------------


def test_examples_match_their_schemas() -> None:
    """worker 몫 영역의 모든 예시가 자기 스키마에 맞고, 모든 스키마에 예시가 있다."""
    root = require_contracts()
    for area in WORKER_AREAS:
        examples = example_paths(area)
        assert examples, f"{area}/examples에 예시가 없다"
        for path in examples:
            assert_contract(schema_for_example(path), load_json(path))
        schemas = {f"{area}/{p.name}" for p in (root / area).glob("*.schema.json")}
        assert schemas == {schema_for_example(p) for p in examples}


def _model_keys(model: type[BaseModel]) -> tuple[set[str], set[str]]:
    """(JSON 키 전체, 필수 키) — alias 기준."""
    fields = model.model_fields
    keys = {f.alias or name for name, f in fields.items()}
    required = {f.alias or name for name, f in fields.items() if f.is_required()}
    return keys, required


def _schema_keys(schema: str, *pointer: str) -> tuple[set[str], set[str]]:
    node = load_json(require_contracts() / schema)
    for key in pointer:
        node = node[key]
    return set(node["properties"]), set(node["required"])


@pytest.mark.parametrize(
    ("model", "schema", "pointer"),
    [
        (FirstQuestionRequest, "ai-worker/questions-first.request.schema.json", ()),
        (NextQuestionRequest, "ai-worker/questions-next.request.schema.json", ()),
        (
            NextQuestionRequest.model_fields["qa_history"].annotation.__args__[0],
            "ai-worker/questions-next.request.schema.json",
            ("properties", "qaHistory", "items"),
        ),
        (AnswerSubmittedPayload, "events/answer.submitted.schema.json", ("properties", "payload")),
        (
            InterviewCompletedPayload,
            "events/interview.completed.schema.json",
            ("properties", "payload"),
        ),
        (
            ScoringRequestedPayload,
            "events/scoring.requested.schema.json",
            ("properties", "payload"),
        ),
        (ReportRequestedPayload, "events/report.requested.schema.json", ("properties", "payload")),
        (
            ReportRequestedItem,
            "events/report.requested.schema.json",
            ("properties", "payload", "properties", "items", "items"),
        ),
    ],
    ids=[
        "first-request",
        "next-request",
        "qa-history-item",
        "answer.submitted",
        "completed",
        "scoring.requested",
        "report.requested",
        "report.requested-item",
    ],
)
def test_worker_input_models_require_only_contract_fields(model, schema, pointer) -> None:
    """worker가 받는 모델이 계약에 없는 키를 요구하지 않는다 (backend가 보내지 않는 필수 키)."""
    keys, required = _model_keys(model)
    schema_keys, schema_required = _schema_keys(schema, *pointer)
    assert keys <= schema_keys
    assert required <= schema_required


@pytest.mark.parametrize(
    ("model", "schema", "pointer"),
    [
        (QuestionResponse, FIRST_RESPONSE, ()),
        (QuestionResponse, NEXT_RESPONSE, ()),
        (ReportGeneratedPayload, REPORT_GENERATED, ("properties", "payload")),
        (
            ScoringFinishedPayload,
            "events/scoring.finished.schema.json",
            ("properties", "payload"),
        ),
        (ReportFinishedPayload, "events/report.finished.schema.json", ("properties", "payload")),
    ],
    ids=[
        "first-response",
        "next-response",
        "report.generated",
        "scoring.finished",
        "report.finished",
    ],
)
def test_worker_output_models_cover_contract_fields(model, schema, pointer) -> None:
    """worker가 보내는 모델의 키가 계약 키와 정확히 같다 (추가 필드 금지, 모든 키 필수)."""
    keys, _ = _model_keys(model)
    assert (keys, keys) == _schema_keys(schema, *pointer)


# --- provider: /ai/v1/questions 응답 ----------------------------------------------------------


def _turn(step: int, qtype: str, question: str, answer: str = "답변") -> dict:
    return {"step": step, "questionType": qtype, "questionText": question, "answerText": answer}


def _next(history: list[dict], next_step: int = 2) -> dict:
    return {
        "sessionId": 1024,
        "occupation": "ICT",
        "experience": "EXPERIENCED",
        "nextStep": next_step,
        "maxQuestions": 5,
        "qaHistory": history,
        "previousQuestions": [],
    }


async def test_first_main_response_matches_contract() -> None:
    response = await _post(_make_app(_default_service()), FIRST, FIRST_BODY)
    assert response.status_code == 200
    assert response.json()["questionType"] == "MAIN"
    assert_contract(FIRST_RESPONSE, response.json())


@pytest.mark.parametrize(
    ("history", "question_type", "has_knowledge"),
    [
        ([_turn(1, "MAIN", "질문 3", "제 경험은 이렇습니다")], "FOLLOW_UP", True),
        ([_turn(1, "MAIN", "지식에 없는 질문")], "FOLLOW_UP", False),
        ([_turn(1, "MAIN", "질문 1"), _turn(2, "FOLLOW_UP", "꼬리")], "MAIN", True),
        ([_turn(1, "MAIN", "질문 1", "")], "MAIN", True),
    ],
    ids=["follow-up", "follow-up-null-knowledge", "main-after-follow-up", "main-no-answer"],
)
async def test_next_response_matches_contract(history, question_type, has_knowledge) -> None:
    body = _next(history, next_step=len(history) + 1)
    response = await _post(_make_app(_default_service()), NEXT, body)
    assert response.status_code == 200
    data = response.json()
    assert data["questionType"] == question_type
    assert (data["knowledgeId"] is not None) is has_knowledge
    assert (data["idealAnswerSummary"] is not None) is has_knowledge
    assert_contract(NEXT_RESPONSE, data)


@pytest.mark.parametrize(
    ("make_app", "path", "body", "status", "code"),
    [
        (lambda: _make_app(_default_service()), FIRST, {"occupation": "XX"}, 422, "INVALID_INPUT"),
        (
            lambda: _make_app(_default_service()),
            NEXT,
            {"sessionId": "x", "qaHistory": []},
            422,
            "INVALID_INPUT",
        ),
        (
            lambda: _make_app(_default_service(items=[])),
            FIRST,
            FIRST_BODY,
            503,
            "KNOWLEDGE_NOT_FOUND",
        ),
        (
            lambda: _make_app(SlowService(), deadline_seconds=0.05),
            NEXT,
            _next([_turn(1, "MAIN", "질문 1")]),
            503,
            "DEADLINE_EXCEEDED",
        ),
        (
            lambda: _make_app(ExplodingService()),
            FIRST,
            FIRST_BODY,
            500,
            "INTERNAL_ERROR",
        ),
    ],
    ids=["422-first", "422-next", "503-knowledge", "503-deadline", "500"],
)
@pytest.mark.parametrize("trace_header", [True, False], ids=["with-trace", "generated-trace"])
async def test_error_response_matches_contract(
    make_app, path, body, status, code, trace_header
) -> None:
    """오류 본문은 traceId 헤더가 없어도(서버가 만든 값) 계약에 맞는다."""
    headers = {"X-Trace-Id": TRACE} if trace_header else None
    response = await _post(make_app(), path, body, headers=headers)
    assert response.status_code == status
    data = response.json()
    assert data["code"] == code
    assert_contract(ERROR_RESPONSE, data)


# --- provider: 요청 예시를 받아들인다 ---------------------------------------------------------


@pytest.mark.parametrize(
    ("path", "name", "schema"),
    [
        (FIRST, "questions-first.request", FIRST_RESPONSE),
        (NEXT, "questions-next.request", NEXT_RESPONSE),
    ],
    ids=["first", "next"],
)
async def test_request_examples_are_accepted(path, name, schema) -> None:
    body = example("ai-worker", name)
    items = [make_item(i) for i in range(1, 6)]
    response = await _post(_make_app(_default_service(items)), path, body)
    assert response.status_code == 200, response.text
    assert_contract(schema, response.json())


# --- provider: report.generated 발행 ---------------------------------------------------------


class _CapturingProducer:
    def __init__(self) -> None:
        self.sent: list[dict] = []

    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    async def send_and_wait(self, topic, value=None, key=None, partition=None, headers=None):
        self.sent.append({"topic": topic, "value": value, "key": key, "headers": headers})


@pytest.mark.parametrize(
    "payload",
    [
        completed_publication(42, 1024, ReportRow(idx=305, total_score=Decimal("87.50"))),
        completed_publication(42, 1024, ReportRow(idx=306, total_score=Decimal("0.00"))),
        completed_publication(42, 1024, ReportRow(idx=307, total_score=Decimal("100.00"))),
        failed_publication(42, 1024),
    ],
    ids=["completed", "completed-0", "completed-100", "failed"],
)
async def test_published_report_generated_matches_contract(payload) -> None:
    """EventPublisher가 브로커로 넘기는 바이트 그대로 검증한다."""
    producer = _CapturingProducer()
    event_id = await EventPublisher(producer).publish_report_generated(
        source_event_id=uuid.uuid4(), trace_id=TRACE, payload=payload
    )
    [record] = producer.sent
    assert record["topic"] == "report.generated"
    body = json.loads(record["value"])
    assert_contract(REPORT_GENERATED, body)
    assert body["eventId"] == str(event_id)
    assert dict(record["headers"])["X-Event-Id"] == str(event_id).encode()


# --- consumer: backend 예시 이벤트를 처리한다 -------------------------------------------------


@pytest.mark.parametrize(
    ("name", "payload_type", "event_type"),
    [
        ("answer.submitted", AnswerSubmittedPayload, EventType.ANSWER_SUBMITTED),
        ("answer.submitted--no-answer", AnswerSubmittedPayload, EventType.ANSWER_SUBMITTED),
        ("interview.completed", InterviewCompletedPayload, EventType.INTERVIEW_COMPLETED),
        # backend Consumer 몫이지만 worker 모델로도 읽혀야 발행 모델이 계약과 어긋나지 않는다
        ("report.generated--completed", ReportGeneratedPayload, EventType.REPORT_GENERATED),
        ("report.generated--failed", ReportGeneratedPayload, EventType.REPORT_GENERATED),
        ("scoring.requested", ScoringRequestedPayload, EventType.SCORING_REQUESTED),
        (
            "scoring.requested--no-answer-without-knowledge",
            ScoringRequestedPayload,
            EventType.SCORING_REQUESTED,
        ),
        ("report.requested", ReportRequestedPayload, EventType.REPORT_REQUESTED),
        ("report.requested--no-tags", ReportRequestedPayload, EventType.REPORT_REQUESTED),
        ("scoring.finished--completed", ScoringFinishedPayload, EventType.SCORING_FINISHED),
        ("scoring.finished--no-answer", ScoringFinishedPayload, EventType.SCORING_FINISHED),
        ("scoring.finished--failed", ScoringFinishedPayload, EventType.SCORING_FINISHED),
        ("report.finished--completed", ReportFinishedPayload, EventType.REPORT_FINISHED),
        ("report.finished--failed", ReportFinishedPayload, EventType.REPORT_FINISHED),
    ],
)
def test_example_events_are_parsed(name, payload_type, event_type) -> None:
    raw = example("events", name)
    envelope: EventEnvelope = parse_envelope(
        json.dumps(raw).encode("utf-8"), payload_type, event_type
    )
    assert str(envelope.event_id) == raw["eventId"]
    assert envelope.trace_id == raw["traceId"]
    assert envelope.occurred_at == datetime.fromisoformat(raw["occurredAt"])
    assert envelope.occurred_at.utcoffset() is not None
    assert envelope.payload.model_dump(by_alias=True, mode="json") == raw["payload"]


# --- 음성 확인: 검증기가 실제로 위반을 잡는다 ------------------------------------------------


def _drop(path: tuple[str, ...]):
    def mutate(doc: dict) -> None:
        node = doc
        for key in path[:-1]:
            node = node[key]
        del node[path[-1]]

    return mutate


def _set(path: tuple[str, ...], value):
    def mutate(doc: dict) -> None:
        node = doc
        for key in path[:-1]:
            node = node[key]
        node[path[-1]] = value

    return mutate


@pytest.mark.parametrize(
    ("name", "mutate"),
    [
        ("events/answer.submitted", _drop(("eventId",))),
        ("events/answer.submitted", _drop(("payload", "answerText"))),
        ("events/answer.submitted", _set(("payload", "sessionId"), "1024")),
        ("events/interview.completed", _drop(("payload", "totalQuestions"))),
        ("events/interview.completed", _set(("occurredAt",), "2026-12-03T11:40:00")),
        ("events/report.generated--completed", _drop(("payload", "status"))),
        ("events/report.generated--completed", _set(("payload", "totalScore"), None)),
        ("events/report.generated--completed", _set(("payload", "extra"), 1)),
        ("events/report.generated--failed", _set(("payload", "reportId"), 305)),
        ("events/report.generated--failed", _set(("eventId",), "not-a-uuid")),
        ("ai-worker/questions-first.response", _drop(("knowledgeId",))),
        ("ai-worker/questions-first.response", _drop(("idealAnswerSummary",))),
        ("ai-worker/questions-next.response--follow-up", _set(("questionType",), "SUB")),
        ("ai-worker/error.response--invalid-input", _drop(("traceId",))),
    ],
    ids=lambda v: v if isinstance(v, str) else "",
)
def test_broken_documents_fail_contract(name, mutate) -> None:
    area, stem = name.split("/", 1)
    doc = copy.deepcopy(example(area, stem))
    schema = f"{area}/{stem.split('--', 1)[0]}.schema.json"
    assert contract_errors(schema, doc) == []
    mutate(doc)
    assert contract_errors(schema, doc), f"{name}: 위반을 잡지 못했다"


@pytest.mark.parametrize(
    ("name", "payload_type", "event_type", "mutate"),
    [
        (
            "answer.submitted",
            AnswerSubmittedPayload,
            EventType.ANSWER_SUBMITTED,
            _drop(("payload", "qaLogId")),
        ),
        (
            "interview.completed",
            InterviewCompletedPayload,
            EventType.INTERVIEW_COMPLETED,
            _drop(("payload", "userId")),
        ),
        (
            "scoring.requested",
            ScoringRequestedPayload,
            EventType.SCORING_REQUESTED,
            _drop(("payload", "knowledgeId")),
        ),
        (
            "scoring.requested",
            ScoringRequestedPayload,
            EventType.SCORING_REQUESTED,
            _set(("payload", "sessionId"), 0),
        ),
        (
            "report.requested",
            ReportRequestedPayload,
            EventType.REPORT_REQUESTED,
            _set(("payload", "items"), []),
        ),
        (
            "report.requested",
            ReportRequestedPayload,
            EventType.REPORT_REQUESTED,
            _set(("payload", "intentCounts"), {"unknown": 1}),
        ),
    ],
    ids=[
        "answer.submitted",
        "interview.completed",
        "scoring.requested-no-knowledge-key",
        "scoring.requested-session-0",
        "report.requested-no-items",
        "report.requested-unknown-intent",
    ],
)
def test_broken_example_events_are_rejected_by_consumer(
    name, payload_type, event_type, mutate
) -> None:
    """계약 위반 이벤트는 worker 파싱이 InvalidEventError(재시도 없이 DLQ)로 바꾼다."""
    doc = copy.deepcopy(example("events", name))
    mutate(doc)
    with pytest.raises(InvalidEventError):
        parse_envelope(json.dumps(doc).encode("utf-8"), payload_type, event_type)

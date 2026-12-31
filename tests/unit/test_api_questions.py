import asyncio
import json
import logging
import random

import httpx
import pytest
from httpx import ASGITransport, AsyncClient

from app.api.deps import get_question_service
from app.api.questions import get_request_deadline_seconds
from app.llm.base import LLMTimeoutError
from app.llm.fake import FakeLLMAdapter
from app.llm.ollama import OllamaAdapter
from app.main import create_app
from app.questions.service import QuestionService
from tests.fakes import FakeEmbedder, FakeRepository
from tests.fakes import make_item as _item

TRACE = "abc123trace"


class ExplodingService:
    async def first_question(self, occupation, experience, previous_questions):
        raise RuntimeError("boom")


class SlowService:
    """데드라인 테스트용. 호출이 취소됐는지 기록한다."""

    def __init__(self, delay: float = 5.0) -> None:
        self.delay = delay
        self.cancelled = False

    async def _sleep(self):
        try:
            await asyncio.sleep(self.delay)
        except asyncio.CancelledError:
            self.cancelled = True
            raise

    async def first_question(self, occupation, experience, previous_questions):
        await self._sleep()

    async def next_question(self, **kwargs):
        await self._sleep()


class InnerTimeoutService:
    """데드라인과 무관한 하위 계층 TimeoutError (데드라인 503으로 오인하면 안 된다)."""

    async def first_question(self, occupation, experience, previous_questions):
        raise TimeoutError("lower layer")


def _make_app(service, deadline_seconds: float | None = None):
    app = create_app(lifespan=None)
    app.dependency_overrides[get_question_service] = lambda: service
    if deadline_seconds is not None:
        app.dependency_overrides[get_request_deadline_seconds] = lambda: deadline_seconds
    return app


def _default_service(items=None, llm=None):
    return QuestionService(
        FakeRepository(items if items is not None else [_item(i) for i in range(1, 6)]),
        FakeEmbedder(),
        llm or FakeLLMAdapter(),
        rng=random.Random(0),
    )


async def _post(app, path: str, json: dict, headers: dict | None = None):
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        return await client.post(path, json=json, headers=headers)


FIRST_BODY = {"occupation": "ICT", "experience": "EXPERIENCED", "previousQuestions": []}


def _next_body(history: list[dict], next_step: int = 2) -> dict:
    return {
        "sessionId": 1024,
        "occupation": "ICT",
        "experience": "EXPERIENCED",
        "nextStep": next_step,
        "maxQuestions": 5,
        "qaHistory": history,
        "previousQuestions": [],
    }


async def test_first_returns_contract_json() -> None:
    response = await _post(
        _make_app(_default_service([_item(8812)])),
        "/ai/v1/questions/first",
        FIRST_BODY,
        headers={"X-Trace-Id": TRACE},
    )
    assert response.status_code == 200
    assert response.json() == {
        "questionType": "MAIN",
        "questionText": "질문 8812",
        "knowledgeId": 8812,
        "idealAnswerSummary": "요약 8812",
    }
    assert response.headers["X-Trace-Id"] == TRACE


async def test_next_follow_up_keeps_null_knowledge_id_key() -> None:
    body = _next_body(
        [
            {
                "step": 1,
                "questionType": "MAIN",
                "questionText": "지식에 없는 질문",
                "answerText": "답변",
            }
        ]
    )
    response = await _post(_make_app(_default_service()), "/ai/v1/questions/next", body)
    assert response.status_code == 200
    data = response.json()
    assert set(data) == {"questionType", "questionText", "knowledgeId", "idealAnswerSummary"}
    assert data["questionType"] == "FOLLOW_UP"
    assert data["knowledgeId"] is None
    assert data["idealAnswerSummary"] is None


async def test_next_after_follow_up_returns_main() -> None:
    body = _next_body(
        [
            {"step": 1, "questionType": "MAIN", "questionText": "질문 1", "answerText": "a"},
            {"step": 2, "questionType": "FOLLOW_UP", "questionText": "꼬리", "answerText": "b"},
        ],
        next_step=3,
    )
    response = await _post(_make_app(_default_service()), "/ai/v1/questions/next", body)
    assert response.status_code == 200
    assert response.json()["questionType"] == "MAIN"


async def test_next_llm_timeout_returns_main_200(caplog) -> None:
    llm = FakeLLMAdapter()
    llm.fail_next(LLMTimeoutError("t"))
    body = _next_body(
        [{"step": 1, "questionType": "MAIN", "questionText": "질문 1", "answerText": "a"}]
    )
    with caplog.at_level(logging.DEBUG):
        response = await _post(_make_app(_default_service(llm=llm)), "/ai/v1/questions/next", body)
    assert response.status_code == 200
    data = response.json()
    assert data["questionType"] == "MAIN"
    assert data["idealAnswerSummary"] == f"요약 {data['knowledgeId']}"
    # 요약 원문은 로그(extra 포함)에 남기지 않는다
    assert caplog.records
    assert all("요약" not in str(vars(record)) for record in caplog.records)


async def test_knowledge_not_found_returns_503_body() -> None:
    response = await _post(
        _make_app(_default_service(items=[])),
        "/ai/v1/questions/first",
        FIRST_BODY,
        headers={"X-Trace-Id": TRACE},
    )
    assert response.status_code == 503
    data = response.json()
    assert data["code"] == "KNOWLEDGE_NOT_FOUND"
    assert data["traceId"] == TRACE
    assert data["message"]
    assert response.headers["X-Trace-Id"] == TRACE


async def test_unhandled_error_returns_500_body_with_trace() -> None:
    response = await _post(
        _make_app(ExplodingService()),
        "/ai/v1/questions/first",
        FIRST_BODY,
        headers={"X-Trace-Id": TRACE},
    )
    assert response.status_code == 500
    assert response.json() == {
        "code": "INTERNAL_ERROR",
        "message": "내부 오류가 발생했습니다.",
        "traceId": TRACE,
    }
    assert response.headers["X-Trace-Id"] == TRACE


@pytest.mark.parametrize(
    "body",
    [
        {"occupation": "XX", "experience": "NEW", "previousQuestions": []},
        {"occupation": "ICT", "previousQuestions": []},
    ],
)
async def test_invalid_request_returns_422(body: dict) -> None:
    response = await _post(
        _make_app(_default_service()), "/ai/v1/questions/first", body, headers={"X-Trace-Id": TRACE}
    )
    assert response.status_code == 422
    data = response.json()
    assert set(data) == {"code", "message", "traceId"}
    assert data["code"] == "INVALID_INPUT"
    assert data["traceId"] == TRACE
    assert "occupation" in data["message"] or "experience" in data["message"]
    assert response.headers["X-Trace-Id"] == TRACE


async def test_first_without_previous_questions_returns_422() -> None:
    body = {"occupation": "ICT", "experience": "EXPERIENCED"}
    response = await _post(_make_app(_default_service()), "/ai/v1/questions/first", body)
    assert response.status_code == 422
    assert "previousQuestions" in response.json()["message"]


async def test_first_excludes_previous_questions() -> None:
    body = {**FIRST_BODY, "previousQuestions": ["질문 1", "질문 2"]}
    response = await _post(_make_app(_default_service()), "/ai/v1/questions/first", body)
    assert response.json()["questionText"] == "질문 3"


async def test_next_excludes_previous_questions() -> None:
    body = _next_body([_history_item(1, "MAIN", "질문 1", "")])
    body["previousQuestions"] = ["질문 2", "질문 3"]
    response = await _post(_make_app(_default_service()), "/ai/v1/questions/next", body)
    assert response.json()["questionText"] == "질문 4"


def _history_item(step: int, qtype: str, question: str, answer: str = "답변") -> dict:
    return {"step": step, "questionType": qtype, "questionText": question, "answerText": answer}


async def test_next_follow_up_uses_previous_main_knowledge_id() -> None:
    body = _next_body([_history_item(1, "MAIN", "질문 3", "제 경험은 이렇습니다")])
    response = await _post(_make_app(_default_service()), "/ai/v1/questions/next", body)
    assert response.status_code == 200
    data = response.json()
    assert set(data) == {"questionType", "questionText", "knowledgeId", "idealAnswerSummary"}
    assert data["questionType"] == "FOLLOW_UP"
    assert data["knowledgeId"] == 3
    assert data["idealAnswerSummary"] == "요약 3"
    assert isinstance(data["questionText"], str) and data["questionText"]


@pytest.mark.parametrize(
    "history",
    [
        # 마지막(step 2)이 FOLLOW_UP, 답변 있음
        [_history_item(1, "MAIN", "질문 1"), _history_item(2, "FOLLOW_UP", "꼬리")],
        # 마지막이 FOLLOW_UP, 무응답
        [_history_item(1, "MAIN", "질문 1"), _history_item(2, "FOLLOW_UP", "꼬리", "")],
        # 순서가 뒤섞여 와도 step 기준 마지막이 FOLLOW_UP
        [_history_item(2, "FOLLOW_UP", "꼬리"), _history_item(1, "MAIN", "질문 1")],
    ],
)
async def test_next_after_follow_up_always_main_with_unused_question(history) -> None:
    """DoD 2: 마지막 문항이 FOLLOW_UP이면 MAIN, 이미 낸 질문은 다시 내지 않는다."""
    llm = FakeLLMAdapter()
    response = await _post(
        _make_app(_default_service(llm=llm)),
        "/ai/v1/questions/next",
        _next_body(history, next_step=3),
    )
    assert response.status_code == 200
    data = response.json()
    assert data["questionType"] == "MAIN"
    assert data["questionText"] not in {"질문 1", "꼬리"}
    assert isinstance(data["knowledgeId"], int)
    assert llm.follow_up_requests == []


async def test_next_with_empty_answer_returns_main() -> None:
    llm = FakeLLMAdapter()
    body = _next_body([_history_item(1, "MAIN", "질문 1", "")])
    response = await _post(_make_app(_default_service(llm=llm)), "/ai/v1/questions/next", body)
    assert response.status_code == 200
    data = response.json()
    assert data["questionType"] == "MAIN"
    assert data["questionText"] != "질문 1"
    assert llm.follow_up_requests == []


@pytest.mark.parametrize(
    "mutate",
    [
        lambda b: b.pop("qaHistory"),
        lambda b: b.pop("sessionId"),
        lambda b: b.pop("previousQuestions"),
        lambda b: b.update(experience="SENIOR"),
        lambda b: b["qaHistory"][0].update(questionType="SUB"),
        lambda b: b["qaHistory"][0].pop("answerText"),
    ],
)
async def test_next_invalid_request_returns_422(mutate) -> None:
    body = _next_body([_history_item(1, "MAIN", "질문 1")])
    mutate(body)
    response = await _post(_make_app(_default_service()), "/ai/v1/questions/next", body)
    assert response.status_code == 422
    assert response.json()["code"] == "INVALID_INPUT"


# --- 요청 데드라인 ---


@pytest.mark.parametrize(
    ("path", "body"),
    [
        ("/ai/v1/questions/first", FIRST_BODY),
        ("/ai/v1/questions/next", _next_body([_history_item(1, "MAIN", "질문 1")])),
    ],
)
async def test_deadline_exceeded_returns_503(path, body, caplog) -> None:
    service = SlowService()
    with caplog.at_level(logging.DEBUG):
        response = await _post(
            _make_app(service, deadline_seconds=0.05), path, body, headers={"X-Trace-Id": TRACE}
        )
    assert response.status_code == 503
    data = response.json()
    assert set(data) == {"code", "message", "traceId"}
    assert data["code"] == "DEADLINE_EXCEEDED"
    assert data["traceId"] == TRACE
    assert response.headers["X-Trace-Id"] == TRACE
    assert service.cancelled is True  # 진행 중인 처리를 취소한다

    records = [r for r in caplog.records if r.getMessage() == "request deadline exceeded"]
    assert len(records) == 1
    record = records[0]
    assert record.levelname == "WARNING"
    assert isinstance(record.elapsedMs, int) and record.elapsedMs >= 50
    assert record.path == path


async def test_deadline_not_exceeded_returns_200() -> None:
    response = await _post(
        _make_app(_default_service(), deadline_seconds=5.0), "/ai/v1/questions/first", FIRST_BODY
    )
    assert response.status_code == 200


async def test_inner_timeout_error_is_not_reported_as_deadline() -> None:
    response = await _post(
        _make_app(InnerTimeoutService(), deadline_seconds=5.0),
        "/ai/v1/questions/first",
        FIRST_BODY,
    )
    assert response.status_code == 500
    assert response.json()["code"] == "INTERNAL_ERROR"


def test_default_deadline_comes_from_settings() -> None:
    assert 0 < get_request_deadline_seconds() < 15


# --- LLM 공백 꼬리질문 → MAIN 대체 ---


async def test_blank_follow_up_from_llm_returns_main_200() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        content = json.dumps({"question_text": "    "})
        return httpx.Response(200, json={"message": {"role": "assistant", "content": content}})

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    llm = OllamaAdapter("http://ollama.test", "test-model", 2.0, client=client)
    body = _next_body([_history_item(1, "MAIN", "질문 1", "제 경험은 이렇습니다")])
    response = await _post(_make_app(_default_service(llm=llm)), "/ai/v1/questions/next", body)
    await client.aclose()

    assert response.status_code == 200
    data = response.json()
    assert data["questionType"] == "MAIN"
    assert data["questionText"].strip()
    assert data["questionText"] != "질문 1"
    assert isinstance(data["knowledgeId"], int)


# --- 422 본문·로그에 입력값을 넣지 않는다 ---

SECRET_ANSWER = "제 주민번호는 900101-1234567이고 연락처는 010-9876-5432입니다"


@pytest.mark.parametrize(
    "mutate",
    [
        lambda b: b["qaHistory"][0].update(questionType="SUB"),  # 같은 항목의 다른 필드 오류
        lambda b: b["qaHistory"][0].update(step="첫번째"),
        lambda b: b["qaHistory"][0].update(answerText=12345),  # 답변 필드 자체의 타입 오류
        lambda b: b.update(sessionId=SECRET_ANSWER),
        lambda b: b.update(previousQuestions=SECRET_ANSWER),
    ],
)
async def test_422_body_and_log_do_not_contain_input(mutate, caplog) -> None:
    body = _next_body([_history_item(1, "MAIN", "질문 1", SECRET_ANSWER)])
    mutate(body)
    with caplog.at_level(logging.DEBUG):
        response = await _post(
            _make_app(_default_service()),
            "/ai/v1/questions/next",
            body,
            headers={"X-Trace-Id": TRACE},
        )
    assert response.status_code == 422
    data = response.json()
    assert data["code"] == "INVALID_INPUT"
    assert "input" not in data and "detail" not in data
    for fragment in ("900101", "010-9876", "주민번호", "첫번째", "12345", "SUB"):
        assert fragment not in response.text

    records = [r for r in caplog.records if r.getMessage() == "request validation failed"]
    assert len(records) == 1
    record = records[0]
    assert record.levelname == "WARNING"
    assert all(set(err) == {"loc", "type"} for err in record.errors)
    dumped = " ".join(f"{r.getMessage()} {r.__dict__}" for r in caplog.records)
    for fragment in ("900101", "010-9876", "첫번째"):
        assert fragment not in dumped


async def test_422_for_malformed_json_body() -> None:
    app = _make_app(_default_service())
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            "/ai/v1/questions/first",
            content=b'{"occupation": "ICT", "experience": ',
            headers={"Content-Type": "application/json", "X-Trace-Id": TRACE},
        )
    assert response.status_code == 422
    assert response.json()["code"] == "INVALID_INPUT"
    assert response.headers["X-Trace-Id"] == TRACE


# --- 오류 응답 형식 공통 ---


@pytest.mark.parametrize(
    ("service", "deadline", "body", "status", "code"),
    [
        (lambda: _default_service(items=[]), None, FIRST_BODY, 503, "KNOWLEDGE_NOT_FOUND"),
        (lambda: SlowService(), 0.05, FIRST_BODY, 503, "DEADLINE_EXCEEDED"),
        (lambda: _default_service(), None, {"occupation": "XX"}, 422, "INVALID_INPUT"),
        (lambda: ExplodingService(), None, FIRST_BODY, 500, "INTERNAL_ERROR"),
    ],
    ids=["knowledge_not_found", "deadline_exceeded", "invalid_input", "internal_error"],
)
async def test_error_responses_share_format_and_trace_header(
    service, deadline, body, status, code
) -> None:
    response = await _post(
        _make_app(service(), deadline_seconds=deadline),
        "/ai/v1/questions/first",
        body,
        headers={"X-Trace-Id": TRACE},
    )
    assert response.status_code == status
    data = response.json()
    assert set(data) == {"code", "message", "traceId"}
    assert data["code"] == code
    assert isinstance(data["message"], str) and data["message"]
    assert data["traceId"] == TRACE
    assert response.headers["X-Trace-Id"] == TRACE
    assert response.headers["content-type"].startswith("application/json")


async def test_error_response_generates_trace_id_when_header_missing() -> None:
    response = await _post(_make_app(_default_service()), "/ai/v1/questions/first", {})
    assert response.status_code == 422
    assert response.json()["traceId"] == response.headers["X-Trace-Id"]
    assert response.headers["X-Trace-Id"]


# --- lifespan: LLM 워밍업 실패가 기동을 막지 않는다 ---


class _FakePool:
    def __init__(self) -> None:
        self.closed = False

    async def open(self, **kwargs) -> None:
        return None

    async def close(self) -> None:
        self.closed = True


class _FakeSentenceTransformerEmbedder(FakeEmbedder):
    def __init__(self, model_name: str) -> None:
        super().__init__()


async def test_lifespan_starts_even_if_llm_warm_up_fails(monkeypatch, caplog) -> None:
    import app.main as app_main

    warm_up_calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        warm_up_calls.append(json.loads(request.content)["model"])
        raise httpx.ConnectError("connection refused", request=request)

    llm_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    llm = OllamaAdapter("http://ollama.test", "test-model", 2.0, client=llm_client)
    pool = _FakePool()
    monkeypatch.setattr(app_main, "create_pool", lambda settings: pool)
    monkeypatch.setattr(app_main, "SentenceTransformerEmbedder", _FakeSentenceTransformerEmbedder)
    monkeypatch.setattr(app_main, "create_llm_adapter", lambda settings: llm)

    application = create_app(lifespan=app_main.lifespan)
    with caplog.at_level("INFO"):
        async with application.router.lifespan_context(application):
            assert isinstance(application.state.question_service, QuestionService)
    await llm_client.aclose()

    assert warm_up_calls == ["test-model"]
    assert pool.closed
    messages = [r.getMessage() for r in caplog.records]
    assert "LLM 워밍업 실패" in messages
    assert "lifespan startup complete" in messages

"""OllamaAdapter: httpx MockTransport로 Ollama 응답·장애를 흉내 낸다."""

import asyncio
import json
import os
import time

import httpx
import pytest

from app.core.enums import Experience, Occupation
from app.llm.base import (
    AnswerEvaluation,
    AnswerEvaluationRequest,
    FollowUpQuestion,
    FollowUpRequest,
    LLMResponseParseError,
    LLMTimeoutError,
    LLMUnavailableError,
)
from app.llm.ollama import OllamaAdapter

BASE_URL = "http://ollama.test"
MODEL = "qwen2.5:3b"

FOLLOW_UP_REQUEST = FollowUpRequest(
    occupation=Occupation.ICT,
    experience=Experience.NEW,
    main_question="협업 중 갈등을 해결한 경험을 말씀해 주세요.",
    answer="코드 리뷰 방식으로 의견이 갈려 규칙을 문서화했습니다.",
)

EVALUATION_REQUEST = AnswerEvaluationRequest(
    occupation=Occupation.ICT,
    experience=Experience.NEW,
    question_text="협업 중 갈등을 해결한 경험을 말씀해 주세요.",
    answer_text="코드 리뷰 방식으로 의견이 갈려 규칙을 문서화했습니다.",
)


def _chat_response(content: str, status: int = 200) -> httpx.Response:
    body = {
        "model": MODEL,
        "message": {"role": "assistant", "content": content},
        "done": True,
    }
    return httpx.Response(status, json=body)


def _adapter(handler, timeout_seconds: float = 2.0) -> tuple[OllamaAdapter, httpx.AsyncClient]:
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return OllamaAdapter(BASE_URL, MODEL, timeout_seconds, client=client), client


async def test_follow_up_success_and_request_body():
    captured: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["url"] = str(request.url)
        captured["body"] = json.loads(request.content)
        return _chat_response('{"question_text": "문서화한 규칙 중 가장 효과가 컸던 것은?"}')

    adapter, client = _adapter(handler)
    result = await adapter.generate_follow_up(FOLLOW_UP_REQUEST)
    await client.aclose()

    assert result.question_text == "문서화한 규칙 중 가장 효과가 컸던 것은?"
    assert captured["url"] == f"{BASE_URL}/api/chat"
    body = captured["body"]
    assert body["model"] == MODEL
    assert body["stream"] is False
    assert body["format"] == FollowUpQuestion.model_json_schema()
    assert body["options"]["temperature"] <= 0.3
    assert [m["role"] for m in body["messages"]] == ["system", "user"]


async def test_evaluate_answer_success():
    def handler(request: httpx.Request) -> httpx.Response:
        return _chat_response(
            json.dumps(
                {"score": 72, "feedback": "구체적입니다. 결과를 덧붙이세요.", "summary": "문서화"}
            )
        )

    adapter, client = _adapter(handler)
    result = await adapter.evaluate_answer(EVALUATION_REQUEST)
    await client.aclose()
    assert result.score == 72


async def test_slow_response_raises_timeout_error():
    async def handler(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(1)
        return _chat_response('{"question_text": "늦은 응답입니다만?"}')

    adapter, client = _adapter(handler, timeout_seconds=0.05)
    with pytest.raises(LLMTimeoutError):
        await adapter.generate_follow_up(FOLLOW_UP_REQUEST)
    await client.aclose()


async def test_httpx_timeout_raises_timeout_error():
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out", request=request)

    adapter, client = _adapter(handler)
    with pytest.raises(LLMTimeoutError):
        await adapter.generate_follow_up(FOLLOW_UP_REQUEST)
    await client.aclose()


@pytest.mark.parametrize("status", [404, 500, 503])
async def test_http_error_status_raises_unavailable(status):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, json={"error": "model failure"})

    adapter, client = _adapter(handler)
    with pytest.raises(LLMUnavailableError) as exc_info:
        await adapter.evaluate_answer(EVALUATION_REQUEST)
    await client.aclose()
    assert str(status) in str(exc_info.value)


async def test_connection_failure_raises_unavailable():
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    adapter, client = _adapter(handler)
    with pytest.raises(LLMUnavailableError):
        await adapter.generate_follow_up(FOLLOW_UP_REQUEST)
    await client.aclose()


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(200, content=b"not json"),
        httpx.Response(200, json={"done": True}),  # message 없음
        _chat_response("꼬리질문은 이것입니다: 왜 그랬나요?"),  # content가 JSON 아님
        _chat_response('{"score": 120, "feedback": "f", "summary": "s"}'),  # 점수 범위 초과
    ],
)
async def test_malformed_response_raises_parse_error(response):
    def handler(request: httpx.Request) -> httpx.Response:
        return response

    adapter, client = _adapter(handler)
    with pytest.raises(LLMResponseParseError):
        await adapter.evaluate_answer(EVALUATION_REQUEST)
    await client.aclose()


async def test_logs_do_not_contain_prompt_or_raw_output(caplog):
    raw = '{"question_text": "규칙을 문서화한 뒤 팀의 반응은 어땠나요?"}'

    def handler(request: httpx.Request) -> httpx.Response:
        return _chat_response(raw)

    adapter, client = _adapter(handler)
    with caplog.at_level("DEBUG", logger="app.llm.ollama"):
        await adapter.generate_follow_up(FOLLOW_UP_REQUEST)
    await client.aclose()

    assert caplog.records
    record = caplog.records[-1]
    assert record.llmOutcome == "success"
    assert record.llmModel == MODEL
    assert isinstance(record.elapsedMs, int)
    dumped = " ".join(f"{r.getMessage()} {r.__dict__}" for r in caplog.records)
    assert FOLLOW_UP_REQUEST.answer not in dumped
    assert "팀의 반응" not in dumped


async def test_aclose_closes_only_owned_client():
    external = httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200)))
    adapter = OllamaAdapter(BASE_URL, MODEL, 1.0, client=external)
    await adapter.aclose()
    assert not external.is_closed
    await external.aclose()

    owned = OllamaAdapter(BASE_URL, MODEL, 1.0)
    await owned.aclose()
    assert owned._client.is_closed


@pytest.mark.llm
async def test_real_ollama_follow_up():
    """실제 Ollama 호출. `pytest -m llm`으로만 실행한다."""
    adapter = OllamaAdapter("http://localhost:11434", MODEL, 30.0)
    try:
        result = await adapter.generate_follow_up(FOLLOW_UP_REQUEST)
    finally:
        await adapter.aclose()
    assert 5 <= len(result.question_text) <= 300


async def test_evaluate_answer_sends_evaluation_schema_and_returns_model():
    captured: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["body"] = json.loads(request.content)
        return _chat_response(
            '```json\n{"score": 0, "feedback": "답변이 없습니다.", "summary": "답변하지 않음"}\n```'
        )

    adapter, client = _adapter(handler)
    result = await adapter.evaluate_answer(EVALUATION_REQUEST)
    await client.aclose()
    assert isinstance(result, AnswerEvaluation)
    assert (result.score, result.summary) == (0, "답변하지 않음")
    assert captured["body"]["format"] == AnswerEvaluation.model_json_schema()


@pytest.mark.parametrize(
    "content",
    [
        '{"score": -1, "feedback": "f", "summary": "s"}',  # 점수 범위 미만
        '{"score": 100.01, "feedback": "f", "summary": "s"}',  # 점수 범위 초과
        '{"score": 50, "feedback": "f"}',  # summary 누락
        '{"score": 50, "feedback": "", "summary": "s"}',  # 빈 피드백
        '{"question_text": "꼬리질문을 잘못 돌려줬나요?"}',  # 다른 스키마
    ],
)
async def test_evaluate_answer_schema_violation_raises_parse_error(content):
    adapter, client = _adapter(lambda request: _chat_response(content))
    with pytest.raises(LLMResponseParseError):
        await adapter.evaluate_answer(EVALUATION_REQUEST)
    await client.aclose()


@pytest.mark.parametrize(
    "content",
    [
        '{"question_text": "짧음"}',  # 5자 미만
        '{"text": "필드 이름이 다릅니다"}',
        "그냥 문장으로 답했습니다",
    ],
)
async def test_follow_up_schema_violation_raises_parse_error(content):
    adapter, client = _adapter(lambda request: _chat_response(content))
    with pytest.raises(LLMResponseParseError):
        await adapter.generate_follow_up(FOLLOW_UP_REQUEST)
    await client.aclose()


@pytest.mark.parametrize(
    "error",
    [
        httpx.InvalidURL("bad url"),  # httpx.HTTPError 하위가 아니다
        RuntimeError("unexpected"),
        KeyError("x"),
    ],
)
async def test_unexpected_exception_is_wrapped_as_unavailable(error, caplog):
    def handler(request: httpx.Request) -> httpx.Response:
        raise error

    adapter, client = _adapter(handler)
    with caplog.at_level("DEBUG", logger="app.llm.ollama"), pytest.raises(LLMUnavailableError):
        await adapter.generate_follow_up(FOLLOW_UP_REQUEST)
    await client.aclose()

    records = [r for r in caplog.records if r.name == "app.llm.ollama"]
    assert len(records) == 1
    assert records[0].llmOutcome == "unavailable"
    assert records[0].levelname == "WARNING"


async def test_closed_client_is_wrapped_as_unavailable():
    adapter, client = _adapter(lambda request: _chat_response('{"question_text": "질문입니다?"}'))
    await client.aclose()
    with pytest.raises(LLMUnavailableError) as exc_info:
        await adapter.evaluate_answer(EVALUATION_REQUEST)
    assert "RuntimeError" in str(exc_info.value)


async def test_invalid_base_url_is_wrapped_as_unavailable():
    adapter = OllamaAdapter("not a url://", MODEL, 1.0)
    try:
        with pytest.raises(LLMUnavailableError):
            await adapter.generate_follow_up(FOLLOW_UP_REQUEST)
    finally:
        await adapter.aclose()


async def test_cancellation_is_not_wrapped(caplog):
    """바깥 취소(요청 데드라인)는 LLMError로 바꾸지 않고 그대로 전파한다."""
    started = asyncio.Event()

    async def handler(request: httpx.Request) -> httpx.Response:
        started.set()
        await asyncio.sleep(10)
        return _chat_response('{"question_text": "도달하지 않습니다?"}')

    adapter, client = _adapter(handler, timeout_seconds=5.0)
    with caplog.at_level("DEBUG", logger="app.llm.ollama"):
        task = asyncio.create_task(adapter.generate_follow_up(FOLLOW_UP_REQUEST))
        await started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    await client.aclose()

    records = [r for r in caplog.records if r.name == "app.llm.ollama"]
    assert len(records) == 1
    assert records[0].llmOutcome == "cancelled"


@pytest.mark.llm
async def test_real_ollama_evaluate_answer():
    """실제 Ollama 채점 호출. `pytest -m llm`으로만 실행한다.

    `OLLAMA_BASE_URL`·`LLM_MODEL` 환경변수가 있으면 그 값을 쓴다.
    """
    base_url = os.environ.get("OLLAMA_BASE_URL", "http://localhost:11434")
    model = os.environ.get("LLM_MODEL", MODEL)
    adapter = OllamaAdapter(base_url, model, 30.0)
    started = time.perf_counter()
    try:
        result = await adapter.evaluate_answer(EVALUATION_REQUEST)
    finally:
        await adapter.aclose()
    elapsed = time.perf_counter() - started

    assert isinstance(result, AnswerEvaluation)
    assert 0 <= result.score <= 100
    assert result.feedback.strip()
    assert result.summary.strip()
    assert elapsed < 8.0, f"채점 호출이 {elapsed:.1f}s 걸렸다 (기준 8s)"

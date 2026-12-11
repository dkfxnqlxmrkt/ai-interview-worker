"""OllamaAdapter: httpx MockTransport로 Ollama 응답·장애를 흉내 낸다."""

import asyncio
import json
import logging
import os
import time

import httpx
import pytest

from app.core.config import Settings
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
from app.llm.ollama import FOLLOW_UP_NUM_PREDICT, OllamaAdapter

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
    assert records[0].levelno == logging.INFO  # 취소는 실패(WARNING)가 아니다 (AIS-51 선점)


async def test_cancelled_evaluation_is_not_timeout_or_unavailable():
    """채점 중 취소(꼬리질문 선점)는 채점 타임아웃 안이라도 LLMError로 바뀌지 않는다."""
    started = asyncio.Event()

    async def handler(request: httpx.Request) -> httpx.Response:
        started.set()
        await asyncio.sleep(10)
        return _chat_response(EVALUATION_CONTENT)

    transport = httpx.MockTransport(handler)
    client = httpx.AsyncClient(transport=transport)
    adapter = OllamaAdapter(
        base_url="http://ollama:11434",
        model="qwen2.5:3b",
        follow_up_timeout_seconds=0.01,  # 꼬리질문 타임아웃과 섞이지 않는다
        evaluation_timeout_seconds=5.0,
        client=client,
    )
    task = asyncio.create_task(adapter.evaluate_answer(EVALUATION_REQUEST))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await client.aclose()


# --- 작업별 타임아웃·keep_alive·워밍업 ---


def _slow_handler(delay: float, content: str):
    async def handler(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(delay)
        return _chat_response(content)

    return handler


EVALUATION_CONTENT = '{"score": 70, "feedback": "구체적입니다.", "summary": "문서화"}'


async def test_request_body_includes_keep_alive():
    bodies: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        bodies.append(body)
        if "question_text" in body["format"]["properties"]:
            return _chat_response('{"question_text": "규칙 문서화 후 변화는요?"}')
        return _chat_response(EVALUATION_CONTENT)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    adapter = OllamaAdapter(BASE_URL, MODEL, 2.0, keep_alive="30m", client=client)
    await adapter.generate_follow_up(FOLLOW_UP_REQUEST)
    await adapter.evaluate_answer(EVALUATION_REQUEST)
    await client.aclose()
    assert [b["keep_alive"] for b in bodies] == ["30m", "30m"]


async def test_keep_alive_omitted_when_none():
    captured: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["body"] = json.loads(request.content)
        return _chat_response('{"question_text": "규칙 문서화 후 변화는요?"}')

    adapter, client = _adapter(handler)
    await adapter.generate_follow_up(FOLLOW_UP_REQUEST)
    await client.aclose()
    assert "keep_alive" not in captured["body"]


async def test_follow_up_times_out_but_evaluation_succeeds_with_same_delay():
    """같은 지연(0.3s)에서 꼬리질문(0.1s)은 타임아웃, 채점(2s)은 성공한다."""
    client = httpx.AsyncClient(
        transport=httpx.MockTransport(_slow_handler(0.3, EVALUATION_CONTENT))
    )
    adapter = OllamaAdapter(BASE_URL, MODEL, 0.1, evaluation_timeout_seconds=2.0, client=client)
    with pytest.raises(LLMTimeoutError) as exc_info:
        await adapter.generate_follow_up(FOLLOW_UP_REQUEST)
    assert "follow_up" in str(exc_info.value)
    result = await adapter.evaluate_answer(EVALUATION_REQUEST)
    await client.aclose()
    assert result.score == 70


async def test_evaluation_times_out_with_its_own_timeout():
    client = httpx.AsyncClient(
        transport=httpx.MockTransport(_slow_handler(1.0, EVALUATION_CONTENT))
    )
    adapter = OllamaAdapter(BASE_URL, MODEL, 5.0, evaluation_timeout_seconds=0.05, client=client)
    with pytest.raises(LLMTimeoutError) as exc_info:
        await adapter.evaluate_answer(EVALUATION_REQUEST)
    await client.aclose()
    assert "evaluate_answer" in str(exc_info.value)


async def test_httpx_request_timeout_is_set_per_operation():
    """httpx 요청 타임아웃도 작업별 값이다 (클라이언트 기본값에 묶이지 않는다)."""
    seen: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.extensions["timeout"])
        if "question_text" in json.loads(request.content)["format"]["properties"]:
            return _chat_response('{"question_text": "규칙 문서화 후 변화는요?"}')
        return _chat_response(EVALUATION_CONTENT)

    # 클라이언트 기본 타임아웃(1s)보다 채점 타임아웃이 길다
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler), timeout=1.0)
    adapter = OllamaAdapter(BASE_URL, MODEL, 8.0, evaluation_timeout_seconds=60.0, client=client)
    await adapter.generate_follow_up(FOLLOW_UP_REQUEST)
    await adapter.evaluate_answer(EVALUATION_REQUEST)
    await client.aclose()
    assert seen[0]["read"] == 8.0
    assert seen[1]["read"] == 60.0


async def test_owned_client_default_timeout_does_not_cap_evaluation():
    adapter = OllamaAdapter(BASE_URL, MODEL, 8.0, evaluation_timeout_seconds=60.0)
    try:
        assert adapter._client.timeout.read >= 60.0
    finally:
        await adapter.aclose()


async def test_warm_up_sends_follow_up_prompt_with_one_token_and_keep_alive(caplog):
    captured: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["url"] = str(request.url)
        captured["body"] = json.loads(request.content)
        # 1토큰 생성이라 content는 JSON이 아니다. 파싱하지 않아야 성공이다.
        return _chat_response("{")

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    adapter = OllamaAdapter(BASE_URL, MODEL, 2.0, keep_alive="30m", client=client)
    with caplog.at_level("DEBUG", logger="app.llm.ollama"):
        assert await adapter.warm_up() is True
    await client.aclose()

    assert captured["url"] == f"{BASE_URL}/api/chat"
    body = captured["body"]
    assert body["model"] == MODEL
    assert body["stream"] is False
    assert [m["role"] for m in body["messages"]] == ["system", "user"]
    assert all(m["content"].strip() for m in body["messages"])
    assert body["format"] == FollowUpQuestion.model_json_schema()
    assert body["options"]["num_predict"] == 1
    assert body["keep_alive"] == "30m"
    record = caplog.records[-1]
    assert (record.levelname, record.llmOperation, record.llmOutcome) == (
        "INFO",
        "warm_up",
        "success",
    )
    assert isinstance(record.elapsedMs, int)


@pytest.mark.parametrize(
    "handler",
    [
        lambda r: (_ for _ in ()).throw(httpx.ConnectError("refused", request=r)),
        lambda r: (_ for _ in ()).throw(RuntimeError("unexpected")),
        lambda r: httpx.Response(404, json={"error": "model not found"}),
        lambda r: httpx.Response(200, content=b"not json"),
    ],
    ids=["connect_error", "unexpected", "http_404", "non_json"],
)
async def test_warm_up_failure_returns_false_without_raising(handler, caplog):
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    adapter = OllamaAdapter(BASE_URL, MODEL, 2.0, client=client)
    with caplog.at_level("DEBUG", logger="app.llm.ollama"):
        assert await adapter.warm_up() is False
    await client.aclose()
    record = caplog.records[-1]
    assert record.levelname == "WARNING"
    assert record.llmOperation == "warm_up"


async def test_warm_up_num_predict_does_not_leak_into_follow_up():
    """워밍업의 num_predict 1이 실제 꼬리질문 요청에 새지 않는다 (꼬리질문은 자체 상한 128)."""
    bodies: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        bodies.append(json.loads(request.content))
        return _chat_response('{"question_text": "규칙 문서화 후 변화는요?"}')

    adapter, client = _adapter(handler)
    await adapter.warm_up()
    await adapter.generate_follow_up(FOLLOW_UP_REQUEST)
    await client.aclose()
    assert bodies[0]["options"]["num_predict"] == 1
    assert bodies[1]["options"]["num_predict"] == FOLLOW_UP_NUM_PREDICT == 128


async def test_num_predict_only_on_follow_up_not_on_evaluation():
    """꼬리질문(동기)만 출력 토큰을 제한한다. 채점은 잘리면 JSON이 깨지므로 제한하지 않는다."""
    bodies: list[dict] = []
    responses = iter(
        [
            '{"question_text": "규칙 문서화 후 변화는요?"}',
            '{"score": 70, "feedback": "좋습니다.", "summary": "요약"}',
        ]
    )

    def handler(request: httpx.Request) -> httpx.Response:
        bodies.append(json.loads(request.content))
        return _chat_response(next(responses))

    adapter, client = _adapter(handler)
    await adapter.generate_follow_up(FOLLOW_UP_REQUEST)
    await adapter.evaluate_answer(EVALUATION_REQUEST)
    await client.aclose()
    assert bodies[0]["options"]["num_predict"] == 128
    assert "num_predict" not in bodies[1]["options"]


def test_default_warm_up_timeout_is_60s():
    assert OllamaAdapter(BASE_URL, MODEL, 8.0)._warm_up_timeout_seconds == 60.0


async def test_warm_up_timeout_returns_false():
    async def handler(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(1)
        return httpx.Response(200, json={"done": True})

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    adapter = OllamaAdapter(BASE_URL, MODEL, 2.0, warm_up_timeout_seconds=0.05, client=client)
    started = time.perf_counter()
    assert await adapter.warm_up() is False
    await client.aclose()
    assert time.perf_counter() - started < 0.5


# --- 실제 Ollama (`pytest -m llm`으로만 실행) ---
# `OLLAMA_BASE_URL`·`LLM_MODEL` 환경변수가 있으면 그 값을 쓴다.


def _real_adapter() -> OllamaAdapter:
    defaults = Settings.model_fields
    return OllamaAdapter(
        os.environ.get("OLLAMA_BASE_URL", "http://localhost:11434"),
        os.environ.get("LLM_MODEL", MODEL),
        # 측정은 아래 assert로 한다. 어댑터 타임아웃은 cold 상태도 견디게 넉넉히 둔다.
        120.0,
        evaluation_timeout_seconds=120.0,
        keep_alive=defaults["llm_keep_alive"].default,
    )


# 측정 요청은 워밍업·예열 요청과 답변을 다르게 해 프롬프트 전체 캐시 적중을 피한다.
# (시스템 프롬프트 접두 캐시는 운영에서도 적중하므로 그대로 둔다)
MEASURED_ANSWER = "배포 일정 문제로 팀원과 갈등이 있었고 우선순위표를 만들어 일정을 재조정했습니다."


async def _unload_model(adapter: OllamaAdapter) -> None:
    """`keep_alive: 0`으로 모델을 내린다. (`ollama stop`과 같다)"""
    async with httpx.AsyncClient(timeout=30.0) as client:
        response = await client.post(
            f"{adapter._base_url}/api/generate",
            json={"model": adapter._model, "keep_alive": 0},
        )
        response.raise_for_status()
        for _ in range(20):
            ps = (await client.get(f"{adapter._base_url}/api/ps")).json()
            if adapter._model not in _loaded_models(ps):
                return
            await asyncio.sleep(0.5)
    pytest.fail(f"모델을 내리지 못했다: {adapter._model}")


def _loaded_models(ps_body: dict) -> list[str]:
    return [m.get("name") or m.get("model") for m in ps_body.get("models", [])]


@pytest.mark.llm
async def test_real_ollama_cold_start_warm_up_then_follow_up():
    """모델을 내린 상태에서 warm_up() 후 곧바로 다른 답변의 꼬리질문 1회가
    동기 한도(llm_timeout_seconds 기본값 11s) 안에 끝나야 한다."""
    limit = Settings.model_fields["llm_timeout_seconds"].default
    adapter = _real_adapter()
    try:
        await _unload_model(adapter)

        started = time.perf_counter()
        assert await adapter.warm_up() is True
        warm_up_elapsed = time.perf_counter() - started
        async with httpx.AsyncClient(timeout=5.0) as client:
            loaded = _loaded_models((await client.get(f"{adapter._base_url}/api/ps")).json())
        assert adapter._model in loaded, f"워밍업 후 /api/ps에 모델이 없다: {loaded}"

        started = time.perf_counter()
        result = await adapter.generate_follow_up(
            FOLLOW_UP_REQUEST.model_copy(update={"answer": MEASURED_ANSWER})
        )
        elapsed = time.perf_counter() - started
    finally:
        await adapter.aclose()
    print(
        f"\n[llm] cold warm_up {warm_up_elapsed:.2f}s -> first follow_up {elapsed:.2f}s "
        f"(limit {limit}s)"
    )
    assert 5 <= len(result.question_text) <= 300
    assert elapsed < limit, (
        f"워밍업({warm_up_elapsed:.2f}s) 직후 첫 꼬리질문이 {elapsed:.2f}s 걸렸다 (기준 {limit}s)"
    )


@pytest.mark.llm
async def test_real_ollama_evaluate_answer():
    """warm 상태 채점은 llm_evaluation_timeout_seconds 기본값(60s) 안에 끝나야 한다.

    워밍업은 꼬리질문 프롬프트로 하므로, 채점 프롬프트는 한 번 호출해 예열한 뒤 다른 입력으로 잰다.
    """
    limit = Settings.model_fields["llm_evaluation_timeout_seconds"].default
    adapter = _real_adapter()
    try:
        assert await adapter.warm_up() is True
        await adapter.evaluate_answer(EVALUATION_REQUEST)
        started = time.perf_counter()
        result = await adapter.evaluate_answer(
            EVALUATION_REQUEST.model_copy(update={"answer_text": MEASURED_ANSWER})
        )
        elapsed = time.perf_counter() - started
    finally:
        await adapter.aclose()
    print(f"\n[llm] evaluate_answer (warm) {elapsed:.2f}s (limit {limit}s)")
    assert isinstance(result, AnswerEvaluation)
    assert 0 <= result.score <= 100
    assert result.feedback.strip()
    assert result.summary.strip()
    assert elapsed < limit, f"채점 호출이 {elapsed:.2f}s 걸렸다 (기준 {limit}s, warm)"


async def test_follow_up_truncated_by_num_predict_raises_parse_error():
    """출력 토큰 상한에 걸려 JSON이 닫히지 않으면 명시적 파싱 예외(서비스는 MAIN 대체)."""
    adapter, client = _adapter(lambda request: _chat_response('{"question_text": "그때 병목을'))
    with pytest.raises(LLMResponseParseError):
        await adapter.generate_follow_up(FOLLOW_UP_REQUEST)
    await client.aclose()


async def test_num_batch_is_same_on_every_call_including_warm_up():
    """선점·타임아웃 뒤 Ollama가 빨리 멈추도록 작은 묶음 크기를 모든 호출에 같은 값으로 건다.

    값이 호출마다 다르면 Ollama가 모델을 다시 올린다.
    """
    from app.llm.ollama import NUM_BATCH

    bodies: list[dict] = []
    responses = iter(
        [
            '{"question_text": "워밍업"}',
            '{"question_text": "규칙 문서화 후 변화는요?"}',
            '{"score": 70, "feedback": "좋습니다.", "summary": "요약"}',
        ]
    )

    def handler(request: httpx.Request) -> httpx.Response:
        bodies.append(json.loads(request.content))
        return _chat_response(next(responses))

    adapter, client = _adapter(handler)
    await adapter.warm_up()
    await adapter.generate_follow_up(FOLLOW_UP_REQUEST)
    await adapter.evaluate_answer(EVALUATION_REQUEST)
    await client.aclose()
    assert NUM_BATCH == 64
    assert [b["options"]["num_batch"] for b in bodies] == [64, 64, 64]

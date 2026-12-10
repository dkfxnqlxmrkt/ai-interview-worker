"""Ollama `/api/chat` 기반 LLM Adapter.

- structured outputs: `format`에 결과 모델의 JSON Schema를 넘겨 JSON 출력을 강제한다.
- 전체 호출을 asyncio.timeout으로 감싸 Core API 응답 한도(15초) 안에서 끝낸다.
- 로그에는 소요 시간·모델·결과 유형만 남긴다. (프롬프트·답변·LLM 원문 금지)
- `LLMError`가 아닌 예외(잘못된 URL, 닫힌 클라이언트 등)도 `LLMUnavailableError`로 감싸
  호출부가 대체 동작(MAIN)을 하게 한다. `asyncio.CancelledError`는 감싸지 않고 그대로 전파한다.
"""

import asyncio
import logging
import time
from typing import Any

import httpx
from pydantic import BaseModel

from app.llm.base import (
    AnswerEvaluation,
    AnswerEvaluationRequest,
    FollowUpQuestion,
    FollowUpRequest,
    LLMResponseParseError,
    LLMTimeoutError,
    LLMUnavailableError,
)
from app.llm.parsing import parse_llm_json
from app.llm.prompts import ChatMessage, build_evaluation_messages, build_follow_up_messages

logger = logging.getLogger(__name__)

DEFAULT_TEMPERATURE = 0.2


class OllamaAdapter:
    def __init__(
        self,
        base_url: str,
        model: str,
        timeout_seconds: float,
        client: httpx.AsyncClient | None = None,
        temperature: float = DEFAULT_TEMPERATURE,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._model = model
        self._timeout_seconds = timeout_seconds
        self._temperature = temperature
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient(timeout=httpx.Timeout(timeout_seconds))

    async def generate_follow_up(self, request: FollowUpRequest) -> FollowUpQuestion:
        return await self._chat("follow_up", build_follow_up_messages(request), FollowUpQuestion)

    async def evaluate_answer(self, request: AnswerEvaluationRequest) -> AnswerEvaluation:
        return await self._chat(
            "evaluate_answer", build_evaluation_messages(request), AnswerEvaluation
        )

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    def _payload(self, messages: list[ChatMessage], result_model: type[BaseModel]) -> dict:
        return {
            "model": self._model,
            "messages": messages,
            "stream": False,
            "format": result_model.model_json_schema(),
            "options": {"temperature": self._temperature},
        }

    async def _chat[T: BaseModel](
        self, operation: str, messages: list[ChatMessage], result_model: type[T]
    ) -> T:
        started = time.perf_counter()
        outcome = "error"
        try:
            async with asyncio.timeout(self._timeout_seconds):
                body = await self._post(self._payload(messages, result_model))
            content = _extract_content(body)
            result = parse_llm_json(content, result_model)
            outcome = "success"
            return result
        except TimeoutError:
            outcome = "timeout"
            raise LLMTimeoutError(
                f"Ollama 응답 타임아웃 ({self._timeout_seconds}s, model={self._model})"
            ) from None
        except LLMTimeoutError:
            outcome = "timeout"
            raise
        except LLMUnavailableError:
            outcome = "unavailable"
            raise
        except LLMResponseParseError:
            outcome = "parse_error"
            raise
        except asyncio.CancelledError:
            # 요청 데드라인 등 바깥 취소. 감싸지 않는다. (BaseException이라 아래에 걸리지 않음)
            outcome = "cancelled"
            raise
        except Exception as exc:
            outcome = "unavailable"
            raise LLMUnavailableError(
                f"Ollama 호출 중 예기치 않은 오류 ({type(exc).__name__}, model={self._model})"
            ) from None
        finally:
            elapsed_ms = round((time.perf_counter() - started) * 1000)
            log = logger.info if outcome == "success" else logger.warning
            log(
                "LLM 호출 완료" if outcome == "success" else "LLM 호출 실패",
                extra={
                    "llmProvider": "ollama",
                    "llmModel": self._model,
                    "llmOperation": operation,
                    "llmOutcome": outcome,
                    "elapsedMs": elapsed_ms,
                },
            )

    async def _post(self, payload: dict) -> Any:
        url = f"{self._base_url}/api/chat"
        try:
            response = await self._client.post(url, json=payload)
        except httpx.TimeoutException:
            raise LLMTimeoutError(f"Ollama HTTP 타임아웃 (model={self._model})") from None
        except httpx.HTTPError as exc:
            raise LLMUnavailableError(
                f"Ollama 연결 실패 ({type(exc).__name__}, url={url})"
            ) from None

        if response.is_error:
            raise LLMUnavailableError(
                f"Ollama HTTP 오류 (status={response.status_code}, model={self._model})"
            )
        try:
            return response.json()
        except ValueError:
            raise LLMResponseParseError(
                f"Ollama 응답 본문이 JSON이 아니다 (length={len(response.content)})"
            ) from None


def _extract_content(body: Any) -> str:
    """`{"message": {"content": "..."}}`에서 모델 출력 텍스트를 꺼낸다."""
    message = body.get("message") if isinstance(body, dict) else None
    content = message.get("content") if isinstance(message, dict) else None
    if not isinstance(content, str):
        raise LLMResponseParseError("Ollama 응답에 message.content가 없다")
    return content

"""Ollama `/api/chat` 기반 LLM Adapter.

- structured outputs: `format`에 결과 모델의 JSON Schema를 넘겨 JSON 출력을 강제한다.
- 타임아웃은 작업별로 다르다. 꼬리질문(동기 API)은 Core API 응답 한도(15초)보다 짧게,
  채점·종합 리포트(Kafka Consumer, 비동기)는 CPU 소형 모델 실측에 맞춰 길게 둔다.
  asyncio.timeout과 httpx 요청 타임아웃 모두 해당 작업 값으로 요청마다 지정한다.
- `keep_alive`를 매 요청에 실어 유휴 후 모델이 내려가지 않게 하고, 기동 시 `warm_up()`으로
  모델을 미리 메모리에 올린다. (`warm_up`은 LLMAdapter 프로토콜 밖의 Ollama 전용 기능)
- 꼬리질문은 `num_predict`로 출력 토큰을 제한한다(동기 한도). 채점·리포트는 제한하지 않는다.
- 로그에는 소요 시간·모델·결과 유형만 남긴다. (프롬프트·답변·LLM 원문 금지)
- `LLMError`가 아닌 예외(잘못된 URL, 닫힌 클라이언트 등)도 `LLMUnavailableError`로 감싸
  호출부가 대체 동작(MAIN)을 하게 한다. `asyncio.CancelledError`는 감싸지 않고 그대로 전파한다.
  (꼬리질문 선점으로 채점·리포트가 취소돼도 LLMError가 되지 않는다. 취소 로그는 INFO)
"""

import asyncio
import logging
import time
from typing import Any

import httpx
from pydantic import BaseModel

from app.core.enums import Experience, Occupation
from app.llm.base import (
    AnswerEvaluation,
    AnswerEvaluationRequest,
    FollowUpQuestion,
    FollowUpRequest,
    LLMResponseParseError,
    LLMTimeoutError,
    LLMUnavailableError,
    ReportRequest,
    ReportResult,
)
from app.llm.parsing import parse_llm_json
from app.llm.prompts import (
    ChatMessage,
    build_evaluation_messages,
    build_follow_up_messages,
    build_report_messages,
)

logger = logging.getLogger(__name__)

DEFAULT_TEMPERATURE = 0.2
# 채점 타임아웃 미지정 시 값 (Settings.llm_evaluation_timeout_seconds 기본값과 같다)
DEFAULT_EVALUATION_TIMEOUT_SECONDS = 60.0
# 리포트 타임아웃 미지정 시 값 (Settings.llm_report_timeout_seconds 기본값과 같다)
DEFAULT_REPORT_TIMEOUT_SECONDS = 120.0
# 기동 워밍업 한도. 실측: 모델 로드 3.4s + 첫 프롬프트 처리 약 11s (2026-12-10, qwen2.5:3b, CPU)
DEFAULT_WARM_UP_TIMEOUT_SECONDS = 60.0
# 꼬리질문 출력 토큰 상한. 실측 출력은 29~73토큰(JSON 래퍼 포함, 2026-12-11 qwen2.5:3b)이다.
# 안내값(100자)을 넘겨 길게 쓰는 경우까지 잘리지 않게 128로 둔다(128토큰 생성 ≈ 10초 상한).
# 잘리면 JSON이 깨져 LLMResponseParseError → MAIN 대체가 된다.
# 채점·리포트(비동기)에는 걸지 않는다(출력이 길고 잘리면 JSON 파싱이 실패한다).
FOLLOW_UP_NUM_PREDICT = 128
# 프롬프트 처리 묶음 크기. Ollama는 요청이 취소돼도 처리 중인 묶음을 마친 뒤에야 멈춘다.
# 기본 512면 선점(AIS-51)·타임아웃 뒤에도 Ollama가 10초 넘게 붙잡혀 있다.
# 실측(2026-12-11, qwen2.5:3b, CPU, 약 1100토큰 프롬프트):
#   512 → 처리 29 tok/s, 취소 뒤 짧은 요청 9.8~13.3s
#   64  → 처리 39 tok/s, 취소 뒤 짧은 요청 3.4s (CPU는 작은 묶음이 오히려 빠르다)
# 러너 옵션이라 요청마다 값이 다르면 Ollama가 모델을 다시 올린다.
# 그래서 모든 호출(워밍업 포함)에 같은 값을 건다.
NUM_BATCH = 64
# 워밍업은 실제 꼬리질문 프롬프트를 1토큰만 생성시킨다. (시스템 프롬프트 처리·런타임 초기화)
_WARM_UP_NUM_PREDICT = 1
_WARM_UP_REQUEST = FollowUpRequest(
    occupation=Occupation.ICT,
    experience=Experience.NEW,
    main_question="최근에 진행한 프로젝트에서 맡은 역할을 말씀해 주세요.",
    answer="백엔드 API 설계와 구현을 맡았습니다.",
)


class OllamaAdapter:
    def __init__(
        self,
        base_url: str,
        model: str,
        follow_up_timeout_seconds: float,
        *,
        evaluation_timeout_seconds: float = DEFAULT_EVALUATION_TIMEOUT_SECONDS,
        report_timeout_seconds: float = DEFAULT_REPORT_TIMEOUT_SECONDS,
        keep_alive: str | None = None,
        warm_up_timeout_seconds: float = DEFAULT_WARM_UP_TIMEOUT_SECONDS,
        client: httpx.AsyncClient | None = None,
        temperature: float = DEFAULT_TEMPERATURE,
    ) -> None:
        """`keep_alive`가 None이면 요청에 넣지 않는다(Ollama 기본값 5분)."""
        self._base_url = base_url.rstrip("/")
        self._model = model
        self._follow_up_timeout_seconds = follow_up_timeout_seconds
        self._evaluation_timeout_seconds = evaluation_timeout_seconds
        self._report_timeout_seconds = report_timeout_seconds
        self._warm_up_timeout_seconds = warm_up_timeout_seconds
        self._keep_alive = keep_alive
        self._temperature = temperature
        self._owns_client = client is None
        # 타임아웃은 요청마다 지정한다(_post). 클라이언트 기본값이 채점 타임아웃을 막지 않게
        # 가장 긴 작업 기준으로 둔다.
        self._client = client or httpx.AsyncClient(
            timeout=httpx.Timeout(
                max(
                    follow_up_timeout_seconds,
                    evaluation_timeout_seconds,
                    report_timeout_seconds,
                    warm_up_timeout_seconds,
                )
            )
        )

    async def generate_follow_up(self, request: FollowUpRequest) -> FollowUpQuestion:
        return await self._chat(
            "follow_up",
            build_follow_up_messages(request),
            FollowUpQuestion,
            self._follow_up_timeout_seconds,
            num_predict=FOLLOW_UP_NUM_PREDICT,
        )

    async def evaluate_answer(self, request: AnswerEvaluationRequest) -> AnswerEvaluation:
        return await self._chat(
            "evaluate_answer",
            build_evaluation_messages(request),
            AnswerEvaluation,
            self._evaluation_timeout_seconds,
        )

    async def generate_report(self, request: ReportRequest) -> ReportResult:
        return await self._chat(
            "generate_report",
            build_report_messages(request),
            ReportResult,
            self._report_timeout_seconds,
        )

    async def warm_up(self) -> bool:
        """모델을 올리고 첫 추론 비용을 미리 치른다. 실패해도 예외 없이 False를 반환한다.

        빈 messages로는 가중치만 올라가고 첫 실제 추론의 프롬프트 처리가 여전히 느리다
        (실측 약 11s). 그래서 고정 샘플의 꼬리질문 프롬프트·format 스키마로 `num_predict: 1`
        생성을 요청한다. 응답 내용은 1토큰이라 JSON이 아니므로 파싱하지 않는다.
        `asyncio.CancelledError`(기동 취소)는 그대로 전파한다.
        """
        started = time.perf_counter()
        payload = self._payload(build_follow_up_messages(_WARM_UP_REQUEST), FollowUpQuestion)
        payload["options"]["num_predict"] = _WARM_UP_NUM_PREDICT
        outcome = "error"
        try:
            async with asyncio.timeout(self._warm_up_timeout_seconds):
                await self._post(payload, self._warm_up_timeout_seconds)
            outcome = "success"
            return True
        except (TimeoutError, LLMTimeoutError):
            outcome = "timeout"
            return False
        except asyncio.CancelledError:
            outcome = "cancelled"
            raise
        except Exception:
            # LLMUnavailableError·LLMResponseParseError·예기치 않은 오류 모두 기동을 막지 않는다
            outcome = "unavailable"
            return False
        finally:
            elapsed_ms = round((time.perf_counter() - started) * 1000)
            log = logger.info if outcome == "success" else logger.warning
            log(
                "LLM 워밍업 완료" if outcome == "success" else "LLM 워밍업 실패",
                extra={
                    "llmProvider": "ollama",
                    "llmModel": self._model,
                    "llmOperation": "warm_up",
                    "llmOutcome": outcome,
                    "elapsedMs": elapsed_ms,
                },
            )

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    def _payload(
        self,
        messages: list[ChatMessage],
        result_model: type[BaseModel],
        num_predict: int | None = None,
    ) -> dict:
        """`num_predict`가 None이면 options에 넣지 않는다(Ollama 기본값, 상한 없음)."""
        options: dict[str, Any] = {"temperature": self._temperature, "num_batch": NUM_BATCH}
        if num_predict is not None:
            options["num_predict"] = num_predict
        payload: dict[str, Any] = {
            "model": self._model,
            "messages": messages,
            "stream": False,
            "format": result_model.model_json_schema(),
            "options": options,
        }
        if self._keep_alive is not None:
            payload["keep_alive"] = self._keep_alive
        return payload

    async def _chat[T: BaseModel](
        self,
        operation: str,
        messages: list[ChatMessage],
        result_model: type[T],
        timeout_seconds: float,
        *,
        num_predict: int | None = None,
    ) -> T:
        started = time.perf_counter()
        outcome = "error"
        try:
            async with asyncio.timeout(timeout_seconds):
                body = await self._post(
                    self._payload(messages, result_model, num_predict), timeout_seconds
                )
            content = _extract_content(body)
            result = parse_llm_json(content, result_model)
            outcome = "success"
            return result
        except TimeoutError:
            outcome = "timeout"
            raise LLMTimeoutError(
                f"Ollama 응답 타임아웃 ({timeout_seconds}s, op={operation}, model={self._model})"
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
            # 취소(꼬리질문 선점·요청 데드라인·종료)는 실패가 아니다. 사유는 취소한 쪽이 남긴다
            if outcome == "success":
                log, message = logger.info, "LLM 호출 완료"
            elif outcome == "cancelled":
                log, message = logger.info, "LLM 호출 취소"
            else:
                log, message = logger.warning, "LLM 호출 실패"
            log(
                message,
                extra={
                    "llmProvider": "ollama",
                    "llmModel": self._model,
                    "llmOperation": operation,
                    "llmOutcome": outcome,
                    "elapsedMs": elapsed_ms,
                },
            )

    async def _post(self, payload: dict, timeout_seconds: float) -> Any:
        url = f"{self._base_url}/api/chat"
        try:
            response = await self._client.post(
                url, json=payload, timeout=httpx.Timeout(timeout_seconds)
            )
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

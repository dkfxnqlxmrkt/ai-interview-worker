"""LLM 접속 확인(`GET /health/llm`). 질문·채점 경로와 무관한 가벼운 점검이다.

- Ollama `/api/tags`(로컬 모델 목록, 추론 없음)를 짧은 타임아웃으로 한 번 호출한다.
- 2xx면 접속 가능. 연결 실패·타임아웃·HTTP 오류·잘못된 URL 모두 예외 없이 False를 돌려준다.
  `asyncio.CancelledError`만 그대로 전파한다.
- 로그에는 결과·소요 시간·오류 유형만 남긴다(URL 없음).
"""

import asyncio
import logging
import time

import httpx

logger = logging.getLogger(__name__)

# E2E 시작 점검용. 접속 불가(연결 거부)는 즉시, 응답 없는 주소도 이 시간 안에 끝난다
LLM_PROBE_TIMEOUT_SECONDS = 1.0


async def probe_ollama(
    base_url: str,
    *,
    timeout_seconds: float = LLM_PROBE_TIMEOUT_SECONDS,
    transport: httpx.AsyncBaseTransport | None = None,
) -> bool:
    """Ollama에 접속할 수 있으면 True. `transport`는 테스트용(httpx.MockTransport)."""
    started = time.perf_counter()
    error_type: str | None = None
    status_code: int | None = None
    try:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_seconds), transport=transport
        ) as client:
            async with asyncio.timeout(timeout_seconds):
                response = await client.get(f"{base_url.rstrip('/')}/api/tags")
        status_code = response.status_code
        reachable = response.is_success
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        error_type = type(exc).__name__
        reachable = False
    logger.info(
        "LLM 접속 확인",
        extra={
            "llmProvider": "ollama",
            "llmReachable": reachable,
            "httpStatus": status_code,
            "errorType": error_type,
            "elapsedMs": round((time.perf_counter() - started) * 1000),
        },
    )
    return reachable

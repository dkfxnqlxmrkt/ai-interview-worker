"""오류 응답. 본문은 `{"code", "message", "traceId"}`.

- `KnowledgeNotFoundError` → 503 `KNOWLEDGE_NOT_FOUND` (FastAPI 예외 핸들러)
- `RequestDeadlineExceededError` → 503 `DEADLINE_EXCEEDED` (FastAPI 예외 핸들러)
- `RequestValidationError` → 422 `INVALID_INPUT` (FastAPI 예외 핸들러). 본문·로그에 입력값을
  넣지 않는다. 오류 위치(`loc`)와 유형(`type`)만 남긴다.
- 처리되지 않은 예외 → 500 `INTERNAL_ERROR` (`UnhandledErrorMiddleware`)

Starlette의 `Exception` 핸들러는 가장 바깥 ServerErrorMiddleware에서 실행돼
`TraceIdMiddleware`보다 밖이다. 그러면 traceId 바인딩이 풀리고 응답 헤더도 빠지므로,
500 처리는 `TraceIdMiddleware` 안쪽에 두는 순수 ASGI 미들웨어로 한다.
"""

import logging
from collections.abc import Sequence
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.api.schemas import ErrorResponse
from app.core.trace import get_trace_id, new_trace_id
from app.questions.service import KnowledgeNotFoundError

logger = logging.getLogger(__name__)

KNOWLEDGE_NOT_FOUND = "KNOWLEDGE_NOT_FOUND"
DEADLINE_EXCEEDED = "DEADLINE_EXCEEDED"
INVALID_INPUT = "INVALID_INPUT"
INTERNAL_ERROR = "INTERNAL_ERROR"

_MAX_REPORTED_ERRORS = 10


class RequestDeadlineExceededError(Exception):
    """동기 질문 API 처리가 요청 데드라인(`request_deadline_seconds`)을 넘겼다."""

    def __init__(self, deadline_seconds: float, elapsed_ms: int) -> None:
        super().__init__(f"요청 처리 시간이 {deadline_seconds}초를 초과했습니다.")
        self.deadline_seconds = deadline_seconds
        self.elapsed_ms = elapsed_ms


def error_response(status_code: int, code: str, message: str) -> JSONResponse:
    body = ErrorResponse(code=code, message=message, trace_id=get_trace_id() or new_trace_id())
    return JSONResponse(status_code=status_code, content=body.model_dump(by_alias=True))


async def _knowledge_not_found_handler(request: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, KnowledgeNotFoundError)
    logger.warning(
        "knowledge not found",
        extra={
            "occupation": exc.occupation.value,
            "experience": exc.experience.value,
            "path": request.url.path,
        },
    )
    return error_response(503, KNOWLEDGE_NOT_FOUND, str(exc))


async def _deadline_exceeded_handler(request: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, RequestDeadlineExceededError)
    logger.warning(
        "request deadline exceeded",
        extra={
            "path": request.url.path,
            "deadlineSeconds": exc.deadline_seconds,
            "elapsedMs": exc.elapsed_ms,
        },
    )
    return error_response(503, DEADLINE_EXCEEDED, str(exc))


def validation_problems(errors: Sequence[Any]) -> list[dict[str, Any]]:
    """검증 오류에서 위치(`loc`)와 유형(`type`)만 꺼낸다. 입력값(`input`)·`ctx`는 버린다."""
    problems = []
    for err in errors[:_MAX_REPORTED_ERRORS]:
        loc = [p if isinstance(p, int) else str(p) for p in err.get("loc", ())]
        problems.append({"loc": loc, "type": str(err.get("type", "unknown"))})
    return problems


def _format_loc(loc: Sequence[Any]) -> str:
    return ".".join(str(p) for p in loc) or "<root>"


async def _validation_error_handler(request: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, RequestValidationError)
    errors = exc.errors()
    problems = validation_problems(errors)
    logger.warning(
        "request validation failed",
        extra={"path": request.url.path, "errorCount": len(errors), "errors": problems},
    )
    detail = ", ".join(f"{_format_loc(p['loc'])}:{p['type']}" for p in problems)
    return error_response(422, INVALID_INPUT, f"요청 형식이 올바르지 않습니다 ({detail})")


def register_exception_handlers(app: FastAPI) -> None:
    app.add_exception_handler(KnowledgeNotFoundError, _knowledge_not_found_handler)
    app.add_exception_handler(RequestDeadlineExceededError, _deadline_exceeded_handler)
    app.add_exception_handler(RequestValidationError, _validation_error_handler)


class UnhandledErrorMiddleware:
    """처리되지 않은 예외를 500 JSON으로 바꾼다. `TraceIdMiddleware`보다 먼저 등록(안쪽)한다."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        response_started = False

        async def tracking_send(message: Message) -> None:
            nonlocal response_started
            if message["type"] == "http.response.start":
                response_started = True
            await send(message)

        try:
            await self.app(scope, receive, tracking_send)
        except Exception:
            logger.exception("unhandled error", extra={"path": scope.get("path")})
            if response_started:
                raise
            response = error_response(500, INTERNAL_ERROR, "내부 오류가 발생했습니다.")
            await response(scope, receive, send)

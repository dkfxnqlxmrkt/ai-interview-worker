"""traceId 컨텍스트와 HTTP `X-Trace-Id` 전파 (contracts.md 1장·4장).

- HTTP: `TraceIdMiddleware`가 요청 헤더를 읽어 바인딩하고 응답 헤더로 돌려준다.
- Kafka: Consumer가 메시지마다 `with bind_trace_id(header_value):`로 감싼다.
"""

import re
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar

from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

TRACE_ID_HEADER = "X-Trace-Id"
_TRACE_ID_HEADER_BYTES = TRACE_ID_HEADER.lower().encode("latin-1")

# 외부에서 들어온 값은 이 형식일 때만 그대로 쓴다. 로그·응답 헤더 오염을 막는다.
# backend `TraceIdFilter`·Kafka 이벤트 본문 traceId와 같은 형식 (Confluence 4-2 1-1).
TRACE_ID_PATTERN = r"^[A-Za-z0-9-]{1,64}$"
_VALID_TRACE_ID = re.compile(TRACE_ID_PATTERN)

_trace_id_var: ContextVar[str | None] = ContextVar("trace_id", default=None)


def new_trace_id() -> str:
    """16자리 소문자 hex. backend가 UUID 앞 16자리를 쓰는 형식과 같다."""
    return uuid.uuid4().hex[:16]


def get_trace_id() -> str | None:
    return _trace_id_var.get()


def is_valid_trace_id(trace_id: str | None) -> bool:
    """앞뒤 공백을 뺀 값이 `TRACE_ID_PATTERN`에 맞는지. `bind_trace_id`가 그대로 쓰는 조건이다."""
    return trace_id is not None and _VALID_TRACE_ID.fullmatch(trace_id.strip()) is not None


def _normalize(trace_id: str | None) -> str:
    if is_valid_trace_id(trace_id):
        return trace_id.strip()
    return new_trace_id()


@contextmanager
def bind_trace_id(trace_id: str | None) -> Iterator[str]:
    """traceId를 바인딩하고 블록이 끝나면 원래 값으로 복원한다.

    값이 없거나 비었거나 형식이 맞지 않으면 새로 생성한다. 바인딩된 값을 돌려준다.
    """
    value = _normalize(trace_id)
    token = _trace_id_var.set(value)
    try:
        yield value
    finally:
        _trace_id_var.reset(token)


def _header_trace_id(scope: Scope) -> str | None:
    for name, value in scope.get("headers", ()):
        if name.lower() == _TRACE_ID_HEADER_BYTES:
            return value.decode("latin-1")
    return None


class TraceIdMiddleware:
    """순수 ASGI 미들웨어. http scope만 처리하고 나머지(lifespan 등)는 그대로 통과시킨다."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        with bind_trace_id(_header_trace_id(scope)) as trace_id:

            async def send_with_trace_id(message: Message) -> None:
                if message["type"] == "http.response.start":
                    headers = MutableHeaders(scope=message)
                    headers[TRACE_ID_HEADER] = trace_id
                await send(message)

            await self.app(scope, receive, send_with_trace_id)

import re

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from app.core.trace import (
    TRACE_ID_HEADER,
    TraceIdMiddleware,
    bind_trace_id,
    get_trace_id,
    new_trace_id,
)


def _app() -> FastAPI:
    app = FastAPI()
    app.add_middleware(TraceIdMiddleware)

    @app.get("/trace")
    async def trace() -> dict[str, str | None]:
        return {"traceId": get_trace_id()}

    return app


async def _get(headers: dict[str, str] | None = None):
    transport = ASGITransport(app=_app())
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        return await client.get("/trace", headers=headers)


def test_new_trace_id_is_16_lower_hex() -> None:
    assert re.fullmatch(r"[0-9a-f]{16}", new_trace_id())


def test_bind_trace_id_restores_previous_value() -> None:
    assert get_trace_id() is None
    with bind_trace_id("outer") as outer:
        assert outer == "outer"
        with bind_trace_id(None) as inner:
            assert re.fullmatch(r"[0-9a-f]{16}", inner)
            assert get_trace_id() == inner
        assert get_trace_id() == "outer"
    assert get_trace_id() is None


def test_bind_trace_id_generates_for_blank() -> None:
    with bind_trace_id("  ") as value:
        assert re.fullmatch(r"[0-9a-f]{16}", value)


async def test_middleware_echoes_incoming_header() -> None:
    response = await _get({TRACE_ID_HEADER: "9f8e7d6c5b4a3210"})
    assert response.headers[TRACE_ID_HEADER] == "9f8e7d6c5b4a3210"
    assert response.json() == {"traceId": "9f8e7d6c5b4a3210"}


async def test_middleware_generates_when_missing() -> None:
    response = await _get()
    trace_id = response.headers[TRACE_ID_HEADER]
    assert re.fullmatch(r"[0-9a-f]{16}", trace_id)
    assert response.json() == {"traceId": trace_id}
    assert get_trace_id() is None


@pytest.mark.parametrize("value", ["a" * 65, "trace.id", "trace_id", "트레이스"])
def test_bind_trace_id_regenerates_invalid_format(value: str) -> None:
    """backend `TraceIdFilter`와 같은 형식(영문·숫자·하이픈 1~64자)이 아니면 새로 만든다."""
    with bind_trace_id(value) as bound:
        assert re.fullmatch(r"[0-9a-f]{16}", bound)


def test_bind_trace_id_keeps_64_chars() -> None:
    value = "A-9" + "a" * 61
    with bind_trace_id(value) as bound:
        assert bound == value

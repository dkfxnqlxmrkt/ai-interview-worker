"""`/health`, `/health/llm`: LLM 모드 확인(E2E 시작 점검용). Ollama는 MockTransport로 흉내 낸다."""

import asyncio

import httpx
import pytest
from httpx import ASGITransport, AsyncClient

from app.api.health import get_llm_probe_transport
from app.core.config import Settings, get_settings
from app.llm.health import probe_ollama
from app.main import create_app

OLLAMA_URL = "http://ollama.test:11434"


def _settings(provider: str) -> Settings:
    return Settings(llm_provider=provider, ollama_base_url=OLLAMA_URL)


def _make_app(provider: str, handler=None):
    app = create_app(lifespan=None)
    app.dependency_overrides[get_settings] = lambda: _settings(provider)
    if handler is not None:
        transport = httpx.MockTransport(handler)
        app.dependency_overrides[get_llm_probe_transport] = lambda: transport
    return app


async def _get(app, path: str) -> httpx.Response:
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        return await client.get(path)


def _fail_handler(request: httpx.Request) -> httpx.Response:
    raise AssertionError("Ollama를 호출하면 안 된다")


@pytest.mark.parametrize("provider", ["fake", "ollama"])
async def test_health_reports_provider_without_calling_llm(provider: str) -> None:
    response = await _get(_make_app(provider, _fail_handler), "/health")
    assert response.status_code == 200
    assert response.json() == {"status": "UP", "llmProvider": provider}


async def test_llm_health_fake_is_reachable_without_calling_ollama() -> None:
    response = await _get(_make_app("fake", _fail_handler), "/health/llm")
    assert response.status_code == 200
    assert response.json() == {"llmProvider": "fake", "reachable": True}


async def test_llm_health_ollama_reachable() -> None:
    requested: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested.append(request)
        return httpx.Response(200, json={"models": []})

    response = await _get(_make_app("ollama", handler), "/health/llm")
    assert response.status_code == 200
    assert response.json() == {"llmProvider": "ollama", "reachable": True}
    assert [(r.method, str(r.url)) for r in requested] == [("GET", f"{OLLAMA_URL}/api/tags")]


def _refuse(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError("connection refused", request=request)


def _timeout(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectTimeout("timed out", request=request)


def _server_error(request: httpx.Request) -> httpx.Response:
    return httpx.Response(500)


@pytest.mark.parametrize("handler", [_refuse, _timeout, _server_error])
async def test_llm_health_ollama_unreachable_returns_200_false(handler) -> None:
    response = await _get(_make_app("ollama", handler), "/health/llm")
    assert response.status_code == 200
    body = response.json()
    assert body == {"llmProvider": "ollama", "reachable": False}
    # URL·호스트를 응답에 노출하지 않는다
    assert "ollama.test" not in response.text


async def test_probe_ollama_real_refused_port_is_false() -> None:
    """실제 네트워크: 닫힌 포트(장애 모드 OLLAMA_BASE_URL)는 예외 없이 False."""
    assert await probe_ollama("http://127.0.0.1:1") is False


async def test_probe_ollama_invalid_url_is_false() -> None:
    assert await probe_ollama("not-a-url") is False


async def test_probe_ollama_slow_response_times_out() -> None:
    async def slow(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(5)
        return httpx.Response(200)

    reachable = await probe_ollama(
        OLLAMA_URL, timeout_seconds=0.05, transport=httpx.MockTransport(slow)
    )
    assert reachable is False

"""상태 확인 엔드포인트. `/ai/v1` 계약 밖(Core API는 호출하지 않는다). E2E·운영 점검용.

- `GET /health`: liveness. 외부 호출 없이 `{"status": "UP", "llmProvider": "fake"|"ollama"}`.
- `GET /health/llm`: LLM 접속 가능 여부. 항상 200.
  `{"llmProvider": "fake"|"ollama", "reachable": true|false}`
  fake면 호출 없이 true, ollama면 `/api/tags`를 약 1초 타임아웃으로 호출한다(app/llm/health.py).
  응답에 Ollama URL·모델·비밀값을 넣지 않는다.
"""

from typing import Annotated

import httpx
from fastapi import APIRouter, Depends

from app.core.config import Settings, get_settings
from app.llm.health import probe_ollama

router = APIRouter(tags=["health"])

SettingsDep = Annotated[Settings, Depends(get_settings)]


def get_llm_probe_transport() -> httpx.AsyncBaseTransport | None:
    """접속 확인에 쓸 httpx transport. 기본은 None(실제 네트워크). 테스트가 바꾼다."""
    return None


@router.get("/health")
async def health(settings: SettingsDep) -> dict[str, str]:
    """liveness. DB·모델·LLM 상태는 확인하지 않는다."""
    return {"status": "UP", "llmProvider": settings.llm_provider}


@router.get("/health/llm")
async def llm_health(
    settings: SettingsDep,
    transport: Annotated[httpx.AsyncBaseTransport | None, Depends(get_llm_probe_transport)],
) -> dict[str, str | bool]:
    """LLM 접속 가능 여부. 접속할 수 없어도 200과 `reachable: false`를 돌려준다."""
    if settings.llm_provider == "fake":
        reachable = True
    else:
        reachable = await probe_ollama(settings.ollama_base_url, transport=transport)
    return {"llmProvider": settings.llm_provider, "reachable": reachable}

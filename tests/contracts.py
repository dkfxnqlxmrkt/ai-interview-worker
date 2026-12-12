"""레포 간 계약(JSON Schema) 검증 도우미 (AIS-31).

- 계약 원본은 backend `src/test/resources/contracts/`다(README 참고). 이 레포는 읽기만 한다.
  Flyway 마이그레이션과 같이 워크스페이스 상대 경로(`../ai-interview-backend/...`)로 찾는다.
  CI는 backend `develop`을 같은 위치에 sparse checkout한다.
- 폴더가 없으면: 로컬은 사유를 남기고 건너뛴다(마이그레이션과 같은 처리). CI(`CI` 환경변수,
  GitHub Actions가 `true`로 둔다)에서는 실패시킨다. 조용히 건너뛰면 계약 검증이 사라진다.
- 스키마는 파일마다 독립이다(`$ref` 없음). Draft 2020-12 + FormatChecker로 검증한다.
- 예시 → 스키마: `<영역>/examples/<이름>[--<분기>].json` → `<영역>/<이름>.schema.json`.
"""

import json
import os
from functools import cache
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator, FormatChecker

REPO_ROOT = Path(__file__).resolve().parents[1]
CONTRACTS_DIR = (
    REPO_ROOT.parent / "ai-interview-backend" / "src" / "test" / "resources" / "contracts"
)
# 이 레포가 검증하는 영역 (rest/는 frontend 몫)
WORKER_AREAS = ("ai-worker", "events")


def _in_ci() -> bool:
    return os.environ.get("CI", "").lower() in {"1", "true", "yes"}


def require_contracts() -> Path:
    """계약 폴더 경로. 없으면 CI는 실패, 로컬은 건너뛴다."""
    if not all((CONTRACTS_DIR / area).is_dir() for area in WORKER_AREAS):
        reason = f"backend 계약 폴더가 없다: {CONTRACTS_DIR} ({', '.join(WORKER_AREAS)})"
        if _in_ci():
            pytest.fail(reason, pytrace=False)
        pytest.skip(reason)
    return CONTRACTS_DIR


def load_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


@cache
def validator(schema: str) -> Draft202012Validator:
    """`schema`는 계약 폴더 기준 상대 경로 (예: `events/report.generated.schema.json`)."""
    document = load_json(require_contracts() / schema)
    Draft202012Validator.check_schema(document)
    return Draft202012Validator(document, format_checker=FormatChecker())


def contract_errors(schema: str, instance: Any) -> list[str]:
    """위반 목록 (`경로: 메시지`). 맞으면 빈 목록."""
    errors = sorted(validator(schema).iter_errors(instance), key=lambda e: list(e.absolute_path))
    return [f"{'/'.join(str(p) for p in e.absolute_path) or '$'}: {e.message}" for e in errors]


def assert_contract(schema: str, instance: Any) -> None:
    errors = contract_errors(schema, instance)
    assert not errors, f"{schema} 계약 위반:\n" + "\n".join(errors)


def example_paths(area: str) -> list[Path]:
    return sorted((require_contracts() / area / "examples").glob("*.json"))


def schema_for_example(example: Path) -> str:
    """예시 파일의 스키마 상대 경로 (`--<분기>` 접미사를 뗀다)."""
    area = example.parent.parent.name
    name = example.stem.split("--", 1)[0]
    return f"{area}/{name}.schema.json"


def example(area: str, name: str) -> Any:
    """예시 본문 (예: `example("events", "report.generated--failed")`)."""
    return load_json(require_contracts() / area / "examples" / f"{name}.json")

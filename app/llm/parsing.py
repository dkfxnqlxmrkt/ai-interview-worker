"""LLM 응답 텍스트 → Pydantic 결과 모델 변환.

LLM 원문은 지원자 답변 일부를 되풀이할 수 있으므로 예외 메시지에 원문을 한 글자도 넣지 않는다.
길이·오류 유형·위치(JSON 오프셋 또는 필드 경로)만 남긴다.
"""

import json
import re

from pydantic import BaseModel, ValidationError

from app.llm.base import LLMResponseParseError

_CODE_FENCE = re.compile(r"^```[a-zA-Z]*\s*\n?(?P<body>.*?)\n?\s*```$", re.DOTALL)


def strip_code_fence(text: str) -> str:
    """앞뒤 공백과 ```json ... ``` 코드 펜스를 벗긴다."""
    stripped = text.strip()
    match = _CODE_FENCE.match(stripped)
    if match:
        return match.group("body").strip()
    return stripped


def parse_llm_json[T: BaseModel](text: str, model: type[T]) -> T:
    """LLM 출력 텍스트를 JSON으로 읽고 결과 모델로 검증한다.

    JSON 문법 오류·객체가 아닌 값·스키마 검증 실패는 모두 LLMResponseParseError로 바꾼다.
    """
    body = strip_code_fence(text)
    if not body:
        raise LLMResponseParseError(f"LLM 응답이 비어 있다 ({model.__name__}, length={len(text)})")

    try:
        data = json.loads(body)
    except json.JSONDecodeError as exc:
        raise LLMResponseParseError(
            f"LLM 응답이 JSON이 아니다 "
            f"({model.__name__}, error={exc.msg!r}, pos={exc.pos}, length={len(text)})"
        ) from None

    if not isinstance(data, dict):
        raise LLMResponseParseError(
            f"LLM 응답 JSON이 객체가 아니다 "
            f"({model.__name__}, type={type(data).__name__}, length={len(text)})"
        )

    try:
        return model.model_validate(data)
    except ValidationError as exc:
        # 입력값(include_input)은 넣지 않는다. 필드 위치와 오류 유형만 남긴다.
        problems = ", ".join(
            f"{'.'.join(str(p) for p in err['loc']) or '<root>'}:{err['type']}"
            for err in exc.errors(include_input=False, include_url=False)
        )
        raise LLMResponseParseError(
            f"LLM 응답이 결과 스키마와 다르다 ({model.__name__}: {problems}, length={len(text)})"
        ) from None

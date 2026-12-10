#!/bin/sh
# PostToolUse(Edit|Write|MultiEdit) 훅
# Claude가 수정한 Python 파일 하나만 Ruff로 포맷·자동 수정한다.
# 남은 린트 오류(문법 오류 포함)는 exit 2로 Claude에게 전달한다.
# 미사용 import·변수(F401, F841)는 편집 도중 생기는 경우가 많아 여기서는 지우지도 보고하지도 않는다.
# (커밋·PR 단계의 `ruff check .`에서 잡는다)

INPUT=$(cat)

if command -v jq >/dev/null 2>&1; then
    FILE_PATH=$(printf '%s' "$INPUT" | jq -r '.tool_input.file_path // empty')
else
    FILE_PATH=$(printf '%s' "$INPUT" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("tool_input",{}).get("file_path",""))')
fi

case "$FILE_PATH" in
    *.py|*.pyi) ;;
    *) exit 0 ;;
esac

[ -f "$FILE_PATH" ] || exit 0
cd "${CLAUDE_PROJECT_DIR:-.}" || exit 0

if [ -x .venv/bin/ruff ]; then
    RUFF=.venv/bin/ruff
elif command -v ruff >/dev/null 2>&1; then
    RUFF=ruff
else
    exit 0  # Ruff가 없으면 건너뛴다 (커밋·PR 단계에서 확인)
fi

if ! OUTPUT=$("$RUFF" format --quiet "$FILE_PATH" 2>&1); then
    echo "ruff format 실패 (대부분 문법 오류): $FILE_PATH" >&2
    printf '%s\n' "$OUTPUT" | head -15 >&2
    exit 2
fi

if ! OUTPUT=$("$RUFF" check --fix --quiet --ignore F401,F841 --output-format concise "$FILE_PATH" 2>&1); then
    echo "ruff check 오류가 남아 있다. 해당 위치를 고친다: $FILE_PATH" >&2
    printf '%s\n' "$OUTPUT" | head -20 >&2
    exit 2
fi

exit 0

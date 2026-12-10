#!/bin/sh
# PreToolUse(Bash) 훅
# git 훅(.githooks)을 우회하는 --no-verify 사용을 차단한다.
# (permissions.deny는 명령 앞부분만 비교하므로 `git commit -m "..." --no-verify` 같은 형태는 이 훅에서 막는다.)
# 커밋 메시지 본문에 포함된 문자열은 오탐하지 않도록 heredoc 본문과 따옴표 안의 내용은 검사에서 제외한다.

INPUT=$(cat)

if command -v jq >/dev/null 2>&1; then
    CMD=$(printf '%s' "$INPUT" | jq -r '.tool_input.command // empty')
else
    CMD=$(printf '%s' "$INPUT" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("tool_input",{}).get("command",""))')
fi

STRIPPED=$(printf '%s\n' "$CMD" | awk '
    delim != "" { if ($0 ~ "^[[:space:]]*" delim "[[:space:]]*$") delim = ""; next }
    {
        print
        if (match($0, /<<-?[[:space:]]*["'\'']?[A-Za-z_][A-Za-z0-9_]*/)) {
            d = substr($0, RSTART, RLENGTH)
            sub(/^<<-?[[:space:]]*["'\'']?/, "", d)
            delim = d
        }
    }' | sed -e "s/'[^']*'//g" -e 's/"[^"]*"//g')

if printf '%s\n' "$STRIPPED" | grep -Eq '(^|[;&|[:space:]])git[[:space:]].*--no-verify'; then
    echo "차단: --no-verify로 git 훅을 우회할 수 없습니다. 커밋 메시지를 CONTRIBUTING.md 형식에 맞게 수정하세요." >&2
    exit 2
fi

exit 0

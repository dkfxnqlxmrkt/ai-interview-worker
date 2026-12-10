#!/bin/sh
# PreToolUse(Edit|Write|MultiEdit) 훅
# DB 스키마의 원본은 ai-interview-backend의 Flyway 마이그레이션이다.
# 이 레포에서 SQL 파일·마이그레이션(Alembic 등)을 만들거나, 이웃 backend 레포의 마이그레이션을 고치는 것을 차단한다.

INPUT=$(cat)

if command -v jq >/dev/null 2>&1; then
    FILE_PATH=$(printf '%s' "$INPUT" | jq -r '.tool_input.file_path // empty')
else
    FILE_PATH=$(printf '%s' "$INPUT" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("tool_input",{}).get("file_path",""))')
fi

case "$FILE_PATH" in
    */db/migration/V*.sql)
        echo "차단: backend Flyway 마이그레이션($FILE_PATH)은 이 레포 세션에서 수정하지 않는다. 스키마 변경이 필요하면 backend 레포에서 새 V{n}__{설명}.sql로 추가하고 Confluence 3-1 문서를 갱신한다." >&2
        exit 2 ;;
    */alembic/*|*/alembic.ini|*/migrations/*|*.sql)
        echo "차단: AI Worker는 DDL·마이그레이션을 두지 않는다($FILE_PATH). 스키마 원본은 backend Flyway다. 테스트 스키마는 backend의 V*.sql을 읽어 적용한다." >&2
        exit 2 ;;
esac

exit 0

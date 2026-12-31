#!/bin/sh
# PreToolUse(Edit|Write|MultiEdit) 훅
# 면접 DB 스키마의 원본은 ai-interview-backend의 Flyway 마이그레이션이다. 이 레포가 관리하는 스키마는
# AI Worker 전용 DB뿐이고, 레포 루트의 migrations/*.py(Alembic)와 alembic.ini로만 만든다(AIS-105).
# 그 밖의 SQL 파일·마이그레이션을 만들거나, 이웃 backend 레포의 마이그레이션을 고치는 것을 차단한다.

INPUT=$(cat)

if command -v jq >/dev/null 2>&1; then
    FILE_PATH=$(printf '%s' "$INPUT" | jq -r '.tool_input.file_path // empty')
else
    FILE_PATH=$(printf '%s' "$INPUT" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("tool_input",{}).get("file_path",""))')
fi
[ -n "$FILE_PATH" ] || exit 0

# `..`이나 링크로 허용 폴더를 빠져나가지 못하게 실제 경로로 비교한다
FILE_PATH=$(realpath -m -- "$FILE_PATH")
REPO=$(realpath -m -- "$(dirname -- "$0")/../..")

case "$FILE_PATH" in
    */db/migration/*)
        echo "차단: backend Flyway 마이그레이션($FILE_PATH)은 이 레포 세션에서 수정하지 않는다. 스키마 변경이 필요하면 backend 레포에서 새 V{n}__{설명}.sql로 추가하고 Confluence 3-1 문서를 갱신한다." >&2
        exit 2 ;;
    "$REPO"/migrations/*.py|"$REPO"/migrations/script.py.mako|"$REPO"/alembic.ini)
        exit 0 ;;
    */alembic/*|*/alembic.ini|*/migrations/*|*.sql)
        echo "차단: 이 레포의 마이그레이션은 AI Worker 전용 DB용 migrations/*.py(Alembic)와 alembic.ini만 허용한다($FILE_PATH). 면접 DB 스키마의 원본은 backend Flyway다. 면접 DB 테스트 스키마는 backend의 V*.sql을 읽어 적용한다." >&2
        exit 2 ;;
esac

exit 0

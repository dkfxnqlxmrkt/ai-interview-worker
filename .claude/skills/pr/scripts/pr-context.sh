#!/usr/bin/env bash
# /pr 스킬용: PR 작성에 필요한 브랜치·이슈·변경 정보를 한 번에 모아 출력한다.
# 읽기 전용이다. 커밋·푸시·PR 생성은 하지 않는다.
# 사용법: pr-context.sh [base 브랜치, 기본 develop]
set -uo pipefail

BASE="${1:-develop}"
cd "$(git rev-parse --show-toplevel)" || exit 1

BRANCH=$(git branch --show-current)
echo "== 브랜치"
echo "current: ${BRANCH:-<detached>}"
if [[ "$BRANCH" == "main" || "$BRANCH" == "develop" || -z "$BRANCH" ]]; then
    echo "STOP: 작업 브랜치가 아니다."
    exit 2
fi

git fetch origin --quiet "$BASE" 2>/dev/null || echo "WARN: origin/$BASE fetch 실패 (오프라인?)"

echo
echo "== 작업 트리"
DIRTY=$(git status --porcelain)
if [[ -n "$DIRTY" ]]; then
    echo "dirty: yes"
    echo "$DIRTY"
else
    echo "dirty: no"
fi

echo
echo "== 관련 이슈 후보"
FROM_BRANCH=$(grep -oiE 'ais-[0-9]+' <<<"$BRANCH" | head -1 | tr '[:lower:]' '[:upper:]')
FROM_COMMITS=$(git log --format='%b' "origin/$BASE..HEAD" | grep -oE 'Refs: AIS-[0-9]+' | sed 's/Refs: //' | sort -u | tr '\n' ' ')
echo "branch: ${FROM_BRANCH:-없음}"
echo "commits: ${FROM_COMMITS:-없음}"

echo
echo "== develop과의 관계"
AHEAD=$(git rev-list --count "origin/$BASE..HEAD")
BEHIND=$(git rev-list --count "HEAD..origin/$BASE")
echo "ahead: $AHEAD"
echo "behind: $BEHIND"
[[ "$AHEAD" == "0" ]] && echo "STOP: $BASE 대비 새 커밋이 없다."
[[ "$BEHIND" != "0" ]] && echo "NOTE: $BASE이 앞서 있다. rebase 여부를 사용자에게 묻는다."

UPSTREAM=$(git rev-parse --abbrev-ref --symbolic-full-name '@{u}' 2>/dev/null || true)
if [[ -n "$UPSTREAM" ]]; then
    UNPUSHED=$(git rev-list --count "$UPSTREAM..HEAD")
    echo "upstream: $UPSTREAM (push 안 된 커밋 $UNPUSHED개)"
else
    echo "upstream: 없음 (첫 push 필요)"
fi

echo
echo "== 기존 PR"
if command -v gh >/dev/null 2>&1; then
    gh pr view --json number,state,url,title --template '{{.state}} #{{.number}} {{.title}} {{.url}}{{"\n"}}' 2>/dev/null || echo "없음"
else
    echo "WARN: gh 미설치"
fi

echo
echo "== 커밋"
git log --format='--- %h %s%n%b' "origin/$BASE..HEAD"

echo
echo "== 변경 파일"
git diff --stat "origin/$BASE...HEAD"

echo
echo "== 리뷰어 주의 항목 (해당 시 PR 본문에 반드시 기재)"
CHANGED=$(git diff --name-only "origin/$BASE...HEAD")
FOUND=0
flag() { # $1 제목, $2 패턴
    local hits
    hits=$(grep -E "$2" <<<"$CHANGED" || true)
    if [[ -n "$hits" ]]; then
        FOUND=1
        echo "[$1]"
        sed 's/^/  /' <<<"$hits"
    fi
}
flag "내부 API 계약 (/ai/v1 요청·응답 변경 확인)" '^app/api/'
flag "Kafka (토픽·헤더·본문·재시도/DLQ 변경 확인)" '^app/consumers/'
flag "DB 쓰기 (Worker 쓰기 책임 범위 확인)" '^app/db/'
flag "LLM·임베딩 (프롬프트·모델·타임아웃)" '^app/(llm|rag)/'
flag "설정 (새 환경변수 확인)" '^(app/core/(config|settings)[^/]*\.py|\.env\.example)$'
flag "빌드·의존성" '^(pyproject\.toml|requirements[^/]*\.txt|uv\.lock|Dockerfile|Jenkinsfile)$'
flag "스키마·DDL (이 레포에 있으면 안 됨)" '(\.sql$|/migrations?/|^alembic)'
[[ "$FOUND" == "0" ]] && echo "없음"
exit 0

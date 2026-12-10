#!/bin/sh
# SessionStart 훅
# 출력은 Claude의 컨텍스트에 추가된다. 레포 초기 설정이 빠졌으면 알려준다.

cd "${CLAUDE_PROJECT_DIR:-.}" || exit 0

if [ "$(git config --get core.hooksPath)" != ".githooks" ]; then
    echo "[setup] git 훅이 꺼져 있다. 사용자에게 'git config core.hooksPath .githooks && git config commit.template .gitmessage.txt' 실행을 안내한다. (CONTRIBUTING.md 초기 설정)"
fi

BRANCH=$(git branch --show-current 2>/dev/null)
case "$BRANCH" in
    main|develop) echo "[branch] 현재 '$BRANCH' 브랜치다. 코드 작업 전에 /start AIS-<번호>로 작업 브랜치를 만든다." ;;
esac

exit 0

---
name: commit
description: 현재 변경을 논리 단위로 나눠 Conventional Commits 형식으로 커밋한다. 브랜치명에서 Jira 이슈를 찾아 Refs footer를 붙인다. 사용법 /commit [추가 지시]
argument-hint: "[추가 지시, 예: 테스트는 따로]"
disable-model-invocation: true
---

# 커밋 작성

추가 지시: $ARGUMENTS

규칙 원본은 CONTRIBUTING.md의 Commit Convention이다. 이 스킬과 다르면 CONTRIBUTING.md를 따른다.

## 절차

1. **사전 확인**
   - 현재 브랜치가 `main` 또는 `develop`이면 커밋하지 않는다. `/start AIS-<번호>`로 작업 브랜치를 먼저 만들라고 안내하고 멈춘다.
   - 변경이 없으면 알리고 끝낸다.

2. **변경 파악**
   ```bash
   git status --short
   git diff
   git diff --staged
   ```
   - 이미 staged된 변경이 있으면 사용자가 의도적으로 고른 것으로 보고, 그 범위를 하나의 커밋으로 우선 다룬다.
   - 아래 파일은 스테이징하지 않는다. 변경되어 있으면 경고만 한다.
     - `.env*`(`.env.example` 제외), `.claude/settings.local.json`, `.venv/`, `__pycache__/`, 캐시(`.pytest_cache/`, `.ruff_cache/`)

3. **커밋 단위 나누기**
   - 하나의 커밋에는 하나의 논리적 변경만 담는다. 성격이 다른 변경이 섞여 있으면 나눌 계획을 먼저 보여주고 확인받는다.
     - 예: 기능 구현(`feat`)과 무관한 리팩토링(`refactor`), 의존성 변경(`build`)은 분리한다.
     - 기능과 그 기능의 테스트는 같은 커밋에 둔다. 테스트만 추가·수정한 경우에만 `test`를 쓴다.
     - 새 의존성(`pyproject.toml`)은 그것을 처음 쓰는 코드와 같은 커밋에 둔다. 의존성 버전만 바꾸면 `build`로 따로 커밋한다.
     - 프롬프트 템플릿과 그 출력을 파싱하는 코드는 같은 커밋에 둔다. (따로 두면 중간 커밋에서 파싱이 깨진다)
   - 파일 단위로 나눌 수 없는 경우(한 파일에 여러 변경)는 억지로 나누지 않고 하나로 커밋한 뒤 body에 적는다.
   - `git add -p` 같은 대화형 명령은 쓰지 않는다. 파일 경로를 지정해 `git add <path>`로 스테이징한다.

4. **메시지 작성**
   ```
   <type>(<scope>): <subject>

   - 변경 이유 / 주요 변경 사항

   Refs: AIS-<번호>
   ```
   - type: `feat` `fix` `refactor` `docs` `test` `chore` `build` `ci` `perf` `style` `revert`
   - scope: 영문 소문자. `app/` 하위 패키지명(`api`, `rag`, `llm`, `consumer`, `scoring`, `db`)이나 영역(`config`, `logging`, `deps`, `claude`)을 쓴다. 최근 커밋(`git log --oneline -20`)의 scope와 맞춘다.
   - subject: 한국어 명령형으로 간결하게(`추가`, `수정`, `삭제`), 마침표 없이, 50자 안팎으로 쓴다.
   - body: 변경 이유나 주요 변경 사항이 제목만으로 드러나지 않을 때만 쓴다.
   - footer: 브랜치명 `ais-<번호>`에서 이슈 번호를 찾아 `Refs: AIS-<번호>`를 적는다. 없으면 사용자에게 묻고, 없다고 하면 생략한다.
   - 호환되지 않는 변경(API 응답 형식, 엔드포인트 삭제 등)은 `feat(api)!:` 또는 footer의 `BREAKING CHANGE: <설명>`으로 표시한다.
   - `Co-Authored-By` 등 attribution 줄은 넣지 않는다.

5. **커밋**
   - 여러 줄 메시지는 임시 파일에 작성해 `git commit -F <파일>`로 커밋한다.
   - `commit-msg` 훅이 거부하면 메시지를 고쳐 다시 커밋한다. `--no-verify`는 쓰지 않는다.
   - 커밋 전에 Python 파일이 포함되어 있으면 `ruff format --check .`와 `ruff check .`가 통과하는지 확인한다. 실패하면 `ruff format . && ruff check --fix .` 후 다시 스테이징한다.

6. **결과 보고**
   - `git log --oneline origin/develop..HEAD`로 이번 브랜치의 커밋 목록을 보여준다.
   - 푸시나 PR 생성은 하지 않는다. 필요하면 `/pr`을 안내한다.

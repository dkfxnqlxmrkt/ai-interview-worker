---
name: start
description: Jira AIS 이슈 작업을 시작한다. 이슈를 확인해 진행 중으로 전환하고 담당자·개인 레이블·일정을 설정한 뒤, develop 최신화 후 규칙에 맞는 작업 브랜치를 생성(또는 기존 브랜치로 재개)한다. 사용법 /start AIS-19
argument-hint: AIS-<번호>
disable-model-invocation: true
---

# Jira 이슈 작업 시작

대상 이슈: $ARGUMENTS

Jira cloudId·필드 ID·개인 레이블 규칙·전환 이름은 [references/jira.md](references/jira.md)를 먼저 읽고 따른다.

## 절차

1. **이슈 확인**
   - `$ARGUMENTS`가 `AIS-<번호>` 형식이 아니면 이슈 키를 물어보고 멈춘다.
   - Atlassian MCP로 이슈를 조회해(getJiraIssue `view: "evidence"`, 링크 포함) 제목, 유형, 상태, 상위 에픽, 설명을 요약해 보여준다.
   - **선행 이슈 확인**: `fields.issuelinks`에서 `is blocked by` 이슈의 상태를 보여준다. 본문 `## 선행조건`의 키와 다르면 그 차이도 알린다.
   - 아래 경우에는 경고하고 계속할지 확인받는다.
     - 상태가 `완료`
     - 유형이 `에픽` (하위 작업 이슈로 시작하도록 안내)
     - 담당자가 본인이 아닌 다른 사람
     - 선행 이슈 중 `완료`가 아닌 것이 있음 (병행 가능한지, 순서를 바꿀지 판단을 돕는다)
   - 본문 섹션이 [references/issue-templates.md](references/issue-templates.md)와 다르면(예상 공수 누락, 선행조건이 키가 아님 등) 알리고, 작업 시작 전에 고칠지 묻는다.

2. **작업 트리 확인**
   - `git status`로 커밋하지 않은 변경이 있으면 진행하지 않고 처리 방법을 묻는다.
     - 커밋(`/commit`) / `git stash push -u -m "<현재 브랜치>"` / 중단

3. **기존 브랜치 확인 (작업 재개)**
   ```bash
   git fetch origin --prune
   git branch -a --list '*ais-<번호>-*'
   ```
   - 로컬이나 원격에 해당 이슈 브랜치가 있으면 새로 만들지 않는다. 그 브랜치로 전환할지 확인받고 `git switch <branch>` 후 6단계로 간다.

4. **develop 최신화**
   ```bash
   git switch develop
   git pull --ff-only
   ```
   - `--ff-only`가 실패하면 로컬 develop에 푸시되지 않은 커밋이 있다는 뜻이다. 강제로 맞추지 말고 중단한 뒤 상황을 보고한다.

5. **브랜치 생성**
   - 유형 결정: Jira 이슈 유형이 `버그`면 `fix/`. 그 외에는 내용으로 판단해서 신규 기능은 `feature/`, 설정·빌드·문서·유지보수는 `chore/`로 정한다.
   - 운영 긴급 수정(`hotfix/`)은 `main`에서 분기해야 하므로 이 스킬로 만들지 않는다. 사용자에게 알리고 멈춘다.
   - 이름 형식: `<type>/ais-<번호>-<영문-요약>` (영문 소문자, 하이픈 구분, 요약은 2~5 단어)
     - 예: `feature/ais-19-kafka-producer`
   - 유형이나 이름이 애매하면 후보를 2~3개 제시하고 확인받는다.
   ```bash
   git switch -c <branch>
   ```

6. **Jira 상태·필드 설정**
   - 상태가 `할 일`이면 `진행 중`으로 전환한다. (transitionJiraIssue, transitionName `진행 중`)
   - 전환한 다음 editJiraIssue로 아래 필드를 설정한다. 진행 중 전환 화면은 `assignee`를 받지 않으므로 전환 요청에 함께 넣지 않는다.
     - 담당자: references/jira.md의 accountId
     - 개인 레이블(`customfield_10131`): 비어 있으면 상위 에픽의 레이블로 설정한다. (references/jira.md의 표 기준) 기본 `labels` 필드는 쓰지 않는다.
     - 시작 날짜(`customfield_10015`): 이 단계에서 `할 일` → `진행 중`으로 전환했으면 오늘로 설정한다. (값이 있어도 덮어쓴다. `할 일` 이슈의 시작 날짜는 비워 두는 것이 규칙이다) 이미 `진행 중`이던 이슈를 재개하면 비어 있을 때만 오늘로 설정한다.
     - 기한(`duedate`): 비어 있으면 이슈의 예상 공수와 상위 에픽 일정을 기준으로 정한다.
   - 시작 날짜 외에 이미 값이 있는 필드는 덮어쓰지 않는다.
   - 우선순위: references/jira.md의 우선순위 규칙으로 판단한다. 현재 값과 다르면 근거와 함께 변경을 제안하고, 확인받은 뒤 바꾼다. (생성 기본값 Medium이 그대로인 경우가 많다)

7. **결과 보고**
   - 브랜치명(신규/재개 구분)과 Jira에서 변경한 항목을 보여준다.
   - 이슈 설명에서 뽑은 작업 범위와 완료 조건을 체크리스트로 정리한다.
   - 구현은 `/implement AIS-<번호>`(서브에이전트 방식)로 진행하자고 안내한다. 한두 파일 수준의 작은 작업이면 직접 구현해도 된다.

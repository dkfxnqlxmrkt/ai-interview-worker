---
name: finish
description: PR 병합 후 마무리한다. 병합 여부와 squash 커밋 제목을 확인하고, develop을 최신화하고, 작업 브랜치를 삭제하고, Jira 이슈를 완료로 전환한다. 사용법 /finish [PR 번호]
argument-hint: "[PR 번호]"
disable-model-invocation: true
---

# 병합 후 마무리

추가 인자: $ARGUMENTS

Jira cloudId·전환 이름·이슈 작성 형식은 [../start/references/jira.md](../start/references/jira.md)를 따른다.

## 절차

1. **대상 PR 확인**
   - `$ARGUMENTS`에 PR 번호가 있으면 그 PR을, 없으면 현재 브랜치의 PR을 대상으로 한다.
     ```bash
     gh pr view [번호] --json number,title,state,headRefName,headRefOid,mergeCommit,url
     ```
   - 현재 브랜치가 `develop`/`main`이고 PR 번호도 없으면 번호를 묻는다.
   - `state`가 `MERGED`가 아니면 아직 병합되지 않았다고 알리고 멈춘다. 브랜치를 삭제하지 않는다.

2. **작업 트리 확인**
   - `git status`로 커밋하지 않은 변경이 있으면 멈추고 처리 방법을 묻는다. (병합 후 생긴 변경은 새 이슈로 다뤄야 할 수 있다)
   - 로컬 작업 브랜치에 PR에 포함되지 않은 커밋이 있는지 확인한다. (squash 병합이라 조상 관계로는 알 수 없으므로 PR의 마지막 커밋과 비교한다)
     ```bash
     git log --oneline <headRefOid>..<headRefName>
     ```
     - 출력이 있으면 그 커밋은 develop에 들어가지 않았다. 목록을 보여주고 브랜치를 삭제해도 되는지 확인받는다.

3. **develop 최신화**
   ```bash
   git switch develop
   git pull --ff-only
   git fetch origin --prune
   ```

4. **squash 커밋 제목 확인**
   ```bash
   git log -1 --format='%h %s' <mergeCommit>
   ```
   - 기대 형식: `<PR 제목> (#<번호>)`
   - 다르면(예: IntelliJ 기본값 `풀 리퀘스트 병합 #n`) 사용자에게 알린다. develop은 force push 금지라 고칠 수 없으므로 기록만 하고, 다음부터 `gh pr merge <번호> --squash`를 쓰라고 안내한다.

5. **작업 브랜치 삭제**
   - Squash Merge라서 `git branch -d`는 "병합되지 않음"으로 실패한다. 1단계에서 `MERGED`를 확인했으므로 `-D`로 삭제한다.
     ```bash
     git branch -D <headRefName>
     ```
   - 원격 브랜치는 GitHub가 병합 후 자동 삭제한다. `git branch -r`에 남아 있으면 알리기만 하고 직접 지우지 않는다.
   - 같은 이슈 번호의 stash가 있으면(`git stash list`) 알려준다.

6. **Jira 완료 처리**
   - PR 제목·본문·브랜치명에서 `AIS-<번호>`를 찾는다. 없으면 이 단계를 건너뛴다.
   - 이슈를 조회해 완료 조건을 보여준다. 이 PR로 이슈 작업이 모두 끝났는지 확인받는다. (한 이슈를 여러 PR로 나눠 작업할 수 있다)
   - 끝났으면 이슈 본문 끝에 `## 작업 결과` 섹션을 덧붙인다. (형식은 [../start/references/issue-templates.md](../start/references/issue-templates.md)의 "작업 결과")
     - 내용은 PR 본문, 브랜치 커밋, Jira 댓글, 이 대화에서 정한 결정 사항에서 모은다. 확인하지 않은 검증 결과는 적지 않는다.
     - 기존 본문은 고치지 않고 끝에 추가만 한다. 본문을 HTML로 읽어 HTML로 다시 쓰면 기존 서식이 유지된다. (getJiraIssue `responseContentFormat: html` → editJiraIssue `contentFormat: html`)
     - 저장하기 전에 추가할 내용을 보여주고 확인받는다.
   - 그다음 `완료`로 전환한다. (transitionName `완료`)
   - **후속 이슈 기록**: `## 작업 결과`의 "후속" 항목이 다른 이슈 키(`AIS-<번호>`)를 가리키면, 그 이슈에도 댓글을 남긴다. 후속 사항이 출처 이슈에만 있으면 그 이슈를 시작할 때 놓치기 쉽기 때문이다.
     - 이슈별로 해당 항목만 모아 한 댓글로 쓴다. 그 이슈를 맡은 사람이 바로 쓸 수 있게 근거(측정값, 설정 키, 관련 문서 절)를 함께 적고, 끝에 `출처: AIS-<이번 이슈> ## 작업 결과`를 붙인다.
     - 대상 이슈가 `완료` 상태면 댓글 대신 새 이슈를 만들지 묻는다.
     - 이슈 키 없이 적힌 후속 항목(예: "후속 이슈 필요")은 새 이슈를 만들지 묻는다. 만들면 작업 결과의 해당 항목을 새 키로 고친다.
     - 저장하기 전에 이슈별 댓글 내용을 작업 결과와 함께 보여주고 확인받는다.
   - 상위 에픽의 하위 이슈가 모두 완료됐으면 에픽도 완료할지 묻는다.

7. **결과 보고**
   - develop 최신 커밋, 삭제한 브랜치, Jira 변경 내역(후속 이슈에 남긴 댓글 포함)을 정리한다.
   - 같은 에픽에서 다음으로 할 `할 일` 이슈를 기한 순으로 1~3개 제안한다. (`/start AIS-<번호>`)

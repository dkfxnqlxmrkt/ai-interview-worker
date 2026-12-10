---
name: spec-sync
description: Confluence AIS 설계 문서(3-1, 3-2, 3-3, 4-2, 4-3)를 다시 읽어 .claude/references/contracts.md를 최신 계약으로 갱신한다. 설계 문서가 바뀌었거나 contract-reviewer가 차이를 보고했을 때 사용한다. 사용법 /spec-sync
disable-model-invocation: true
---

# 계약 요약 동기화

`.claude/references/contracts.md`는 Confluence 원본의 요약이다. 원본이 바뀌면 이 파일을 맞춘다. 반대 방향(요약을 기준으로 Confluence 수정)은 하지 않는다.

## 절차

1. **버전 확인**
   - contracts.md 상단 표의 페이지 ID와 "마지막 동기화" 줄의 버전을 읽는다.
   - 각 페이지를 getConfluenceContent(`cloudId` `f5461b81-bba9-46ec-99f0-135d53349543`, `content_format: markdown`, `detail: full`)로 읽고 `metadata.version.number`를 비교한다.
   - 모두 같으면 "변경 없음"을 알리고 끝낸다.

2. **변경 내용 추출**
   - 버전이 바뀐 페이지에서 Worker에 영향이 있는 부분만 본다.
     - 3-1: Worker가 읽고 쓰는 테이블·컬럼, 새 마이그레이션
     - 3-2: 3장(내부 AI API), 2-1 진행 규칙 중 문항·질문 유형 규칙
     - 3-3: 전체 (토픽, 헤더, 본문, 정합성, 쓰기 책임, 상태 전이)
     - 4-2: 1장 로그 형식, CI의 worker 단계
     - 4-3: AI Worker·DLQ 테스트 기준
   - 페이지의 버전 메시지(`metadata.version.message`)에 이슈 키가 있으면 함께 적는다.

3. **변경안 확인받기**
   - contracts.md의 어느 절이 어떻게 바뀌는지 diff 형태로 보여주고 확인받는다.
   - 계약이 바뀌어 **이미 구현된 코드가 달라져야** 하면 영향 받는 파일을 `grep`으로 찾아 함께 보고한다. 코드는 이 스킬에서 고치지 않는다.

4. **갱신**
   - contracts.md를 수정하고 "마지막 동기화" 줄의 날짜와 버전을 갱신한다.
   - CLAUDE.md "개발 규칙"이나 에이전트 정의(`.claude/agents/*.md`)의 규칙과 충돌하면 그것도 함께 고칠지 묻는다.

5. **결과 보고**
   - 바뀐 페이지·버전, 갱신한 절, 코드 영향 목록. 영향이 있으면 Jira 이슈를 만들지 또는 현재 이슈에서 처리할지 묻는다.

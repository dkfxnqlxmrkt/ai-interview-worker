# AI Worker 계약 요약

AI Worker가 지켜야 하는 외부 계약(API·Kafka·DB)을 Confluence 설계 문서에서 뽑아 정리한 것이다.
**원본은 Confluence다.** 이 파일과 원본이 다르면 원본을 따르고, `/spec-sync`로 이 파일을 갱신한다.

| 문서 | 내용 | 링크 |
| --- | --- | --- |
| 2-1 | 아키텍처·ADR | https://dkfxnqlxmrkt.atlassian.net/wiki/spaces/AIS/pages/13991937 |
| 3-1 | DB ERD·Flyway DDL | https://dkfxnqlxmrkt.atlassian.net/wiki/spaces/AIS/pages/38830087 |
| 3-2 | REST·SSE API (3장: 내부 AI API) | https://dkfxnqlxmrkt.atlassian.net/wiki/spaces/AIS/pages/38830092 |
| 3-3 | Kafka 이벤트·정합성 | https://dkfxnqlxmrkt.atlassian.net/wiki/spaces/AIS/pages/38961167 |
| 4-2 | ELK 로그·CI/CD | https://dkfxnqlxmrkt.atlassian.net/wiki/spaces/AIS/pages/38633496 |
| 4-3 | 테스트·k6 기준 | https://dkfxnqlxmrkt.atlassian.net/wiki/spaces/AIS/pages/38469643 |

**기계 검증 원본**은 backend `src/test/resources/contracts/`(JSON Schema 2020-12와 예시, README에 규칙)다. 1장 API·2장 이벤트 본문은 `tests/unit/test_contracts.py`(+ 통합 테스트의 `assert_contract`)가 이 폴더로 검증한다. 계약을 바꿀 때는 원본 문서 → backend 계약 폴더 → 이 레포 순서다(이 레포에서 계약 파일을 만들거나 고치지 않는다).

마지막 동기화: 2026-12-30 (3-1 v16(2026-12-31), 3-2 v37(2026-12-31), 3-3 v28·7장은 v31(2026-12-31), 4-2 v6, 4-3 v2)

---

## 1. 내부 동기 API (Core API → AI Worker, 3-2 문서 3장)

- 내부망 전용(k3s ClusterIP, Ingress 없음), 인증 없음. 로컬 주소 `http://localhost:8000`
- Core API 타임아웃: **연결 2초, 응답 15초**. Core API는 재시도하지 않는다. → Worker는 15초 안에 응답해야 하고, LLM 호출 타임아웃은 그보다 짧게 둔다.
- Core API는 응답 시간 초과를 `504 AI_WORKER_TIMEOUT`으로, 연결 실패·4xx·5xx·**계약과 다른 응답**(예: 빈 `questionText`)을 `503 AI_WORKER_UNAVAILABLE`로 처리한다. 응답 필드 이름·타입을 바꾸지 않는다.
- 요청 헤더 `X-Trace-Id`를 받아 `contextvars`에 바인딩하고 로그에 남긴다. 없거나 형식(`^[A-Za-z0-9-]{1,64}$`)이 틀리면 받지 않고 16자리 소문자 hex로 새로 만든다. (4-2 문서 1-1, AIS-68)

### `POST /ai/v1/questions/first`

```json
// 요청
{ "occupation": "ICT", "experience": "EXPERIENCED", "previousQuestions": ["..."] }
// 응답 200
{ "questionType": "MAIN", "questionText": "...", "knowledgeId": 8812, "idealAnswerSummary": "..." }
```

pgvector에서 직군·경력으로 필터링해 첫 질문을 고른다.

- `previousQuestions`(AIS-83): 지난 면접의 본질문 원문. 필수, 없으면 `[]`. 같은 사용자·직군·경력의 다른 세션에서 나온 `MAIN` 문항이며 중복 없이 가장 최근에 나온 순서다. 본질문을 고를 때 제외한다.
- **새 질문이 없을 때**(`/next`의 본질문·대체 본질문도 같음): `previousQuestions` 전체 제외 → 앞쪽(최근) 절반(홀수면 올림)만 제외 → 제외하지 않음 순서로 다시 고른다. 같은 면접에서 이미 낸 질문은 항상 제외한다. 그래도 없으면 `KNOWLEDGE_NOT_FOUND`.

### `POST /ai/v1/questions/next`

```json
// 요청
{
  "sessionId": 1024, "occupation": "ICT", "experience": "EXPERIENCED",
  "nextStep": 2, "maxQuestions": 5,
  "qaHistory": [
    { "step": 1, "questionType": "MAIN", "questionText": "...", "answerText": "..." }
  ],
  "previousQuestions": ["..."]
}
// 응답 200
{ "questionType": "FOLLOW_UP", "questionText": "...", "knowledgeId": 8812, "idealAnswerSummary": "..." }
```

- **꼬리질문 연속 1회 제한:** `qaHistory` 마지막이 `FOLLOW_UP`이면 반드시 `MAIN`을 반환한다.
- 최대 문항 수 검사는 Core API가 한다. `maxQuestions`·`nextStep`은 남은 문항에 맞춰 질문을 고르는 참고값이다. (기본 5문항에서 본질문 최소 3개)
- `knowledgeId`: 근거 `interview_knowledge.idx`. 꼬리질문은 **직전 본질문의 값**, 근거가 없으면 `null`.
- `idealAnswerSummary`(AIS-104, `/first`도 같음): `knowledgeId`가 가리키는 지식의 `answer_summary` 원문. 꼬리질문은 **직전 본질문의 값**, 꼬리질문 생성 실패로 대신 낸 본질문은 그 본질문의 값이다. 근거나 요약이 없으면 `null`이며 키는 생략하지 않는다. Core API가 문항에 저장한다.
- `answerText`가 빈 문자열이면 무응답이다.
- `previousQuestions`: `/first`와 같다. 현재 세션의 문항은 들어 있지 않다(`qaHistory`로 제외). 꼬리질문 생성 실패로 대신 내는 본질문에도 적용한다.

### Worker 오류 응답 (3-2 문서 3-3)

Core API는 본문을 해석하지 않고 상태 코드로만 처리한다(4xx·5xx → 503, 시간 초과 → 504). 본문은 로그 추적용이다.

```json
{ "code": "KNOWLEDGE_NOT_FOUND", "message": "...", "traceId": "9f8e7d6c5b4a3210" }
```

| HTTP | code | 상황 |
| --- | --- | --- |
| `422` | `INVALID_INPUT` | 요청 형식·값 검증 실패 (입력값은 본문에 담지 않음) |
| `503` | `KNOWLEDGE_NOT_FOUND` | 해당 직군·경력에 출제할 질문이 남아 있지 않음 |
| `503` | `DEADLINE_EXCEEDED` | 요청 처리 시간이 13초(`REQUEST_DEADLINE_SECONDS`)를 넘김 |
| `500` | `INTERNAL_ERROR` | 그 밖의 오류 (DB 장애 등) |

- `/next`에서 LLM 호출이 실패하면(시간 초과·오류·형식 위반) 오류로 응답하지 않고 본질문(`MAIN`)을 반환한다.

### 공통 값

| 필드 | 값 |
| --- | --- |
| `occupation` | `BM` `SM` `PS` `RND` `ICT` `ARD` `MM` (AI Hub 직군 코드) |
| `experience` | `NEW` `EXPERIENCED` |
| `questionType` | `MAIN` `FOLLOW_UP` |

---

## 2. Kafka (3-3 문서 1~3장)

### 토픽

| 토픽 | Producer | Key | Consumer Group | DLQ |
| --- | --- | --- | --- | --- |
| `answer.submitted` | Core API | `sessionId` | `ai-answer-analyzer` (Worker) | `answer.submitted.dlq` |
| `interview.completed` | Core API | `sessionId` | `ai-report-generator` (Worker) | `interview.completed.dlq` |
| `scoring.requested` | Core API | `sessionId` | `ai-scoring-worker` (Worker) | `scoring.requested.dlq` |
| `scoring.finished` | **Worker** | `sessionId` | `interview-scoring-result` (Core API) | `scoring.finished.dlq` |
| `report.requested` | Core API | `sessionId` | `ai-report-worker` (Worker) | `report.requested.dlq` |
| `report.finished` | **Worker** | `sessionId` | `interview-report-result` (Core API) | `report.finished.dlq` |
| `report.generated` | **Worker**, Core API(분석 타임아웃 `FAILED`) | `userId` | 알림 서비스. 화면 알림은 그룹 없이, 이메일은 `notification-email` | `report.generated.dlq` |

- `scoring.*`·`report.requested`·`report.finished`는 새 흐름이다(아래 "요청·결과 이벤트"). Core API 설정으로 켜기 전에는 요청이 오지 않는다. 그때까지 `answer.submitted`·`interview.completed`를 그대로 처리한다.
- Worker는 `user.withdrawn`(회원 탈퇴)을 읽지 않는다. 면접 기록은 Core API가 이 이벤트를 받아 지운다(3-3 문서 3-1).
- 위 토픽은 Core API가 선언한다(파티션 3, 복제 1. `user.withdrawn`은 계정 서비스가 선언·발행한다). **Worker는 토픽을 만들지 않고 자동 생성에 의존하지 않는다.**
- DLQ 이름은 `<원본>.dlq`, 원본과 **같은 파티션**에 적재한다.
- 파티션이 3개이므로 Worker Pod는 3개까지만 병렬 소비 효과가 있다. (4-3 문서 k6 시나리오 2)

### 헤더·직렬화

| 헤더 | 값 |
| --- | --- |
| `X-Trace-Id` | 발행 시점 traceId. Consumer는 `contextvars`에 바인딩 |
| `X-Event-Id` | 본문 `eventId`와 같은 UUID |
| `X-Retry-Count` | 원본 발행 `0`. 재시도를 모두 실패해 DLQ에 적재할 때 `3`. 블로킹 재시도 중에는 바꾸지 않음. DLQ에서 재처리(Replay)할 때는 `0`으로 다시 발행 |

- 헤더와 본문의 `eventId`·`traceId`는 항상 같아야 한다. 비즈니스 로직(멱등성 등)은 **본문** 값을 쓴다. 헤더는 추적용.
- 본문 `traceId`도 `^[A-Za-z0-9-]{1,64}$` 형식이다. 어기면 계약 위반으로 재시도 없이 DLQ. (4-2 문서 1-1, AIS-68)
- 키는 문자열, 값은 UTF-8 JSON. `__TypeId__` 같은 타입 헤더는 없다.
- `occurredAt`은 오프셋 포함 ISO-8601(`+09:00`).
- `eventId`: `interview.completed`는 Core API가 재발행할 때마다 새로 만든다(3-3 문서 2-2). `report.generated`는 Worker가 (원본 eventId, status)로 결정적 UUID(uuid5)를 만든다 — 같은 원본 이벤트를 재처리·재발행해도 eventId가 같아 이메일은 알림 서비스의 `processed_events`가, 화면 알림은 프론트엔드가 SSE `id`로 중복을 거른다.
- 이메일 등 개인정보를 이벤트에 넣지 않는다. 필요한 서비스가 계정의 내부 API(3-2 문서 4장)로 조회한다.

### 이벤트 본문

공통 봉투: `{ eventId, traceId, eventType, occurredAt, payload }`

| eventType | payload |
| --- | --- |
| `ANSWER_SUBMITTED` | `sessionId, userId, qaLogId, step, occupation, experience, questionText, answerText` |
| `INTERVIEW_COMPLETED` | `sessionId, userId, occupation, experience, totalQuestions` (`SKIPPED` 제외 문항 수). 같은 세션에 재발행될 수 있음(아래 `finish` 재호출) |
| `REPORT_GENERATED` (Worker 발행, 분석 타임아웃은 Core API) | `sessionId, userId, reportId, totalScore, status` — `status`는 `COMPLETED`/`FAILED`, `FAILED`면 `reportId`·`totalScore`는 `null` |

### 요청·결과 이벤트 (3-3 문서 7장, AIS-106)

Worker가 면접 DB 없이 채점·리포트를 계산해 결과를 이벤트로 돌려주는 흐름이다. 본문 원본은 backend `contracts/events/`의 JSON Schema다.

| eventType | payload |
| --- | --- |
| `SCORING_REQUESTED` | `sessionId, qaLogId, occupation, experience, questionText, answerText, knowledgeId`(근거가 없으면 `null`) |
| `SCORING_FINISHED` | `sessionId, qaLogId, requestId, status, score, feedback, summary, intents, emotions` |
| `REPORT_REQUESTED` | `sessionId, occupation, experience, items[step, questionType, questionText, answerText, score, feedback], intentCounts, emotionCounts` |
| `REPORT_FINISHED` | `sessionId, requestId, status, categoryScores, overallFeedback, strengths, weaknesses` (총점은 Core API가 계산) |

- `status`는 `COMPLETED`/`FAILED`이고 `FAILED`면 결과 값이 모두 `null`이다. `requestId`는 요청의 `eventId`, `traceId`는 요청의 값, 결과의 `eventId`는 (요청 `eventId`, `status`)로 만든 uuid5다.
- **면접 DB와 `processed_events`를 읽지도 쓰지도 않는다.** 같은 요청이 두 번 오면 다시 계산하고 Core API가 거른다. 모범 답안만 `knowledgeId`로 Worker DB에서 읽는다(`null`이거나 행이 없으면 모범 답안 없이 채점, 접속 실패는 재시도).
- 재시도(1·2·4초)와 처리 예산(480초)은 옛 처리와 같다. 모두 실패하면 요청을 DLQ에 넣고 `FAILED` 결과를 보낸다. 형식이 잘못된 요청은 DLQ에만 넣는다.
- **결과 발행이 확인된 뒤에만 오프셋을 커밋한다.** 발행이 실패하면 계산한 결과를 들고 발행만 다시 시도한다(1초부터 최대 30초 간격, 포기하지 않음). 발행 대기는 처리 예산에 넣지 않는다. 종료·리밸런스 때는 커밋하지 않고 끝내며, 다음 소유자가 처음부터 다시 처리한다.
- 채점은 다음 질문이 저장된 뒤에 요청되므로 세션 대기와 3초 지연을 쓰지 않는다(Worker 결정: 옛 채점이 세션 대기를 마친 뒤와 같다). 리포트는 옛 처리처럼 3초 지연한다. 동시 1건·꼬리질문 우선·선점은 그대로다.

### 정합성 정책

아래 1~3과 "Consumer별 처리"는 옛 처리(`answer.submitted`·`interview.completed`)의 규칙이다. 4의 재시도·DLQ는 새 처리에도 적용한다.

1. **커밋 후 발행:** `report.generated`는 DB 커밋이 확정된 뒤 발행한다. Producer `acks=all`, `enable.idempotence=true`.
2. **멱등성:** Worker의 두 Consumer는 비즈니스 로직과 **같은 트랜잭션**에서
   `INSERT INTO processed_events (event_id, consumer_group) VALUES (:eventId, :group) ON CONFLICT DO NOTHING`
   을 실행하고, 반영 행이 0이면 즉시 건너뛴다. 자기 Consumer Group 이름으로만 기록한다.
3. **레이스 컨디션 가드 (`interview.completed`):** 리포트 생성 전 세션의 `analysis_status IN ('PENDING','ANALYZING')` 문항을 확인 → 짧게 대기(Backoff) → 여전히 `PENDING`인 문항과 `FAILED` 문항(`answer.submitted` 처리가 DLQ로 간 문항)을 리포트 워커가 **직접 채점**한 뒤 리포트 생성. `SKIPPED`는 제외. 그래서 `finish` 재호출로 재분석하면 채점에 실패했던 문항도 다시 채점된다.
   - Worker 결정(AIS-22): 대기 후에도 `ANALYZING`에 멈춘 문항(채점 중 프로세스 중단 등)도 리포트 워커가 인수해 직접 채점한다. 직접 채점 후 `SKIPPED`가 아닌 미채점 문항이 남으면 리포트를 만들지 않고 재시도한다.
4. **Retry·DLQ:** 실패 시 Exponential Backoff `1초 → 2초 → 4초`, 최대 3회 재시도 후 `*.dlq` 적재. 역직렬화 실패·계약 위반처럼 재시도해도 성공할 수 없는 오류는 **재시도 없이** 바로 DLQ. DLQ 적재 시 `traceId`·`dlqTopic` 필드를 포함한 `ERROR` JSON 로그.
   - `interview.completed`가 DLQ로 가면 세션을 `FAILED`로 바꾸고 `report.generated`(`status: FAILED`)를 발행한다.
- 발행 유실 대비: `answer.submitted`가 유실돼도 리포트 워커가 `PENDING` 문항을 직접 채점하므로 복구된다.

### Consumer별 처리

**`answer.submitted` (`ai-answer-analyzer`)**
- 문항 채점·피드백 생성 → `interview_qa_logs` 분석 필드 저장, `PENDING → ANALYZING → COMPLETED/FAILED`
- 꼬리질문은 만들지 않는다. (동기 API `/questions/next` 담당)

**`interview.completed` (`ai-report-generator`)**
- 레이스 가드 후 종합 리포트(`category_scores` 포함) 저장 + 같은 트랜잭션에서 세션 `COMPLETED`, `completed_at` → 커밋 후 `report.generated`(`COMPLETED`) 발행
- 리포트가 이미 있으면(`interview_reports.session_idx` UNIQUE, 재발행 이벤트) 새로 만들지 않고 상태 전환·발행만 한다.
- 세션이 `FAILED`(타임아웃)여도 리포트 생성에 성공하면 `COMPLETED`로 복구한다.

---

## 3. DB 쓰기 책임·상태 전이 (3-3 문서 4장)

같은 PostgreSQL 서버의 DB 두 개를 쓴다(AIS-105, 2-1 문서 5-6·3-1 문서 14-2).

| DB | 접속 | Worker가 하는 일 | 스키마 원본 |
| --- | --- | --- | --- |
| 면접 DB `ai_interview` | `DB_*` | 문항·세션 읽기, 채점·리포트·`processed_events` 쓰기(아래 표) | backend Flyway. Worker는 DDL을 실행하지 않는다 |
| Worker DB `ai_interview_worker` | `WORKER_DB_*` | 지식(`interview_knowledge`) 읽기, LLM 게이트 조율(advisory lock, `LISTEN/NOTIFY`) | 이 레포의 Alembic(`migrations/`). 데이터는 data-pipeline이 넣는다 |

- `WORKER_DB_NAME`이 없으면 지식·조율도 면접 DB를 쓴다. 전환 전 환경과 되돌리기용이다.
- 면접 DB에도 옛 `interview_knowledge`가 남아 있다(분리가 끝나면 삭제). Worker DB의 테이블은 구조와 번호(`idx`)가 같다.

### Worker가 쓰는 것 (이 외에는 쓰지 않는다)

| 테이블 | 컬럼 | 시점 |
| --- | --- | --- |
| `interview_qa_logs` | `score`, `ai_feedback`, `answer_summary`, `answer_emotions`, `answer_intents`, `analysis_status` | 두 Consumer |
| `interview_reports` | 행 생성 (`total_score`, `category_scores`, `overall_feedback`, `strengths`, `weaknesses`) | `interview.completed` |
| `interview_sessions` | `status → COMPLETED`, `completed_at` | 리포트 저장과 같은 트랜잭션 |
| `interview_sessions` | `status → FAILED` | `interview.completed` DLQ 적재 시 |
| `processed_events` | `(event_id, 자기 consumer_group)` | 각 Consumer |

Core API 소유(쓰지 않음): 세션 생성·`IN_PROGRESS → ANALYZING`·`IN_PROGRESS → NO_ANSWER`·`finished_at`, 문항 질문 행(`question_*`, `knowledge_idx`, `ideal_answer_summary`), 답변(`answer_text`, `answer_word_count`, `answer_time_sec`), `SKIPPED` 처리, 분석 타임아웃 `FAILED`, 탈퇴 회원의 세션 삭제(문답·리포트 포함)와 `withdrawn_users`.

### `answer_intents`·`answer_emotions` JSON 형식 (3-3 문서 6-6, AIS-46)

AI Hub 라벨링 데이터의 `answer.intent`·`answer.emotion`과 같은 형식의 배열. 문항 채점 때 함께 저장하며, 태깅할 문장이 없으면 `[]`.

```json
[{"text": "답변 원문에서 그대로 자른 문장", "expression": "", "category": "personality"}]
```

- `text`: 답변 원문의 문장 그대로. Worker가 답변을 문장으로 나눠 번호를 붙이고, LLM은 번호와 category만 고른다(범위 밖 번호·허용 밖 category는 버림).
- `expression`: 세부 코드는 정의 문서가 없어 항상 `""`.
- `category` 허용 값
  - intent: `technology`·`attitude`(실무·직무 면접), `background`·`personality`·`etc`(인성 면접)
  - emotion: `positive`·`negative`·`neutral`
- 활용: intent는 문항 피드백(지식 행 `intent_category`와 비교)과 종합 리포트 집계, emotion은 종합 리포트 집계에만 쓴다.
- `question_emotions`·`question_intents`는 원천 데이터가 없어 쓰지 않는다(Core API 소유).

### 상태 전이

```text
세션: IN_PROGRESS ──finish──▶ ANALYZING ──리포트 저장──▶ COMPLETED
          │                      │  ▲                      ▲
          │   DLQ 적재 / 타임아웃  ▼  │ finish 재호출          │ 늦게 성공한 리포트
          │                    FAILED ─────────────────────┘
          └──finish(내용 있는 답변 없음)──▶ NO_ANSWER (최종, 리포트 없음)

문항(analysis_status): PENDING ─▶ ANALYZING ─▶ COMPLETED | FAILED
                       PENDING(미답변) ──finish──▶ SKIPPED
```

- `NO_ANSWER`(AIS-80): 내용이 있는 답변이 없으면 Core API가 이 상태로 끝내고 `interview.completed`를 발행하지 않는다. 이미 제출된 빈 답변의 `answer.submitted` 채점은 그대로 한다.
- `ABANDONED`(AIS-82): 24시간이 지난 `IN_PROGRESS` 세션을 Core API가 응답할 때만 계산하는 값이다. DB `status`는 `IN_PROGRESS` 그대로다.
- 상태 변경은 **조건부 갱신**(`UPDATE ... WHERE status = :expected`)으로 해서 동시 요청 시 한쪽만 성공하게 한다.
- **분석 타임아웃 (3-3 문서 4-4):** Core API 스케줄러가 1분마다 `ANALYZING`이고 `finished_at`부터 10분이 지난 세션을 `FAILED`로 바꾸고, 커밋한 뒤 `report.generated`(`status: FAILED`)를 발행한다. 재발행하면 `finished_at`이 갱신돼 다시 센다. 리포트 생성은 그 안에 끝나야 한다.
- **`finish` 재호출 (3-3 문서 4-3):** `ANALYZING`이면 `finished_at`부터 1분(`app.interview.reanalysis-interval`)이 지났을 때만 `finished_at`을 갱신하고 `interview.completed`를 새 eventId로 재발행한다. `FAILED`면 `ANALYZING`으로 바꾸고 재발행. `COMPLETED`·`NO_ANSWER`·`ABANDONED`면 409. 따라서 처리가 1분을 넘으면 같은 세션 이벤트가 파티션에 더 쌓일 수 있다.

### 주요 테이블 (Worker 관련 컬럼)

```sql
interview_sessions (idx, user_idx, occupation, experience, status, created_at, completed_at, finished_at)
interview_qa_logs  (idx, session_idx, step, question_type, question_text, knowledge_idx,
                    ideal_answer_summary,
                    answer_text, answer_word_count, answer_time_sec,
                    answer_emotions JSONB, answer_intents JSONB, answer_summary, ai_feedback,
                    score DECIMAL(5,2), analysis_status, ...)  -- UNIQUE(session_idx, step)
interview_reports  (idx, session_idx UNIQUE, total_score DECIMAL(5,2) NOT NULL, category_scores JSONB NOT NULL,
                    overall_feedback TEXT NOT NULL, strengths JSONB NOT NULL, weaknesses JSONB NOT NULL, created_at)
interview_knowledge (idx, occupation, experience, intent_category, question_text, ideal_answer,
                     answer_summary, embedding vector(768))  -- HNSW vector_cosine_ops
processed_events   (event_id UUID, consumer_group VARCHAR(100), processed_at) -- PK(event_id, consumer_group)
```

- `user_idx`는 회원 번호만 담는다. 회원 테이블은 계정 서비스(`ai-interview-account`)의 전용 DB(`ai_interview_account`)에 있다. 면접 DB에는 외래 키(V11, AIS-99)도 테이블(V12, AIS-101)도 없다. Worker는 회원 데이터를 읽거나 쓰지 않는다.
- `knowledge_idx`는 Worker DB `interview_knowledge.idx`의 논리 참조다(FK 없음, DB가 달라 조인할 수 없다). NULL이거나 없는 idx면 모범 답안 없이 채점한다. Worker DB 접속 실패는 다른 DB 오류처럼 재시도한다.
- `category_scores`: `{"expertise", "logic", "communication", "attitude"}`, 각 0~100. `score`·`total_score`는 0~100, 소수 둘째 자리.
- V5(3-1 문서 6장, AIS-67): 리포트 네 컬럼 NOT NULL에 CHECK 추가 — `category_scores`는 네 범주가 모두 JSON 숫자인 객체, `strengths`·`weaknesses`는 JSON 배열(빈 배열 허용). 점수 범위(0~100)는 DB가 아니라 Worker 검증(pydantic)과 계약 테스트가 맡는다.

### 임베딩

- `interview_knowledge.embedding`은 `ai-interview-data-pipeline`이 `jhgan/ko-sroberta-multitask`(768차원, `normalize_embeddings=True`)로 만들었다. **질의 임베딩도 같은 모델·정규화로 만든다.** 다른 모델로 바꾸면 지식 베이스 재적재가 필요하다.
- 유사도는 코사인 거리(`<=>`), 직군·경력 메타데이터 필터를 함께 건다. 목표 `p95 < 50ms` (4-3 문서).

---

## 4. 로그 (4-2 문서 1장)

- `python-json-logger`로 stdout JSON 한 줄 로그. 필드:
  ```json
  {"timestamp": "2026-12-03T12:15:00.123+09:00", "level": "ERROR", "service": "ai-worker",
   "traceId": "9f8e7d6c5b4a3210", "sessionId": 1024, "dlqTopic": "answer.submitted.dlq",
   "message": "..."}
  ```
- `traceId`는 HTTP `X-Trace-Id` 또는 Kafka 헤더에서 꺼내 `contextvars`로 모든 로그에 붙인다.
- `dlqTopic` 필드가 있으면 Logstash가 `dlq_error` 태그를 붙인다 → DLQ 적재 로그에만 넣는다.
- CI(4-2 문서 2장): `develop` 대상 PR은 테스트 워크플로(`test`, 필수 체크)만 돈다(AIS-65). `develop` push는 테스트 뒤 GHCR에 이미지를 올려 로컬 k3d에 자동 배포한다(AIS-73). `main` push는 배포 워크플로(테스트 → GHCR 이미지 → gitops `k8s/overlays/prod` 태그 PR, AIS-29).

## 5. 테스트 기준 (4-3 문서)

- `pytest` + `httpx`: pgvector RAG 검색 결과 매핑, **LLM JSON 파싱 실패 시 예외 처리** 검증
- DLQ: LLM 504 타임아웃 모킹 시 3회 재시도 후 `*.dlq` 격리 (Testcontainers Kafka)
- AIS-21 DoD: 직전 문항이 `FOLLOW_UP`이면 `MAIN` 반환 테스트
- 레포 간 계약 테스트(4-3 문서 1-1, AIS-31): `pytest` + `jsonschema`로 질문 API 응답·오류 응답, 요청 예시 수용, 발행하는 `report.generated`(COMPLETED·FAILED)를 스키마로 검증하고 backend 예시 이벤트를 Consumer가 파싱하는지 본다. 음성 확인(필수 필드 누락·타입 변경·추가 필드는 실패)도 한다. CI는 backend `develop`의 계약 폴더를 읽고, 없으면 실패한다(건너뛰지 않음).
- AIS-22 DoD: 강제 오류 → 3회 재시도 → DLQ, 세션 `FAILED`·`report.generated(FAILED)` / 마지막 답변과 종료 이벤트 동시 발생 시 누락 없이 리포트 생성

## 6. 알림 처리 (3-3 문서 5장, 알림 서비스)

- 알림 서비스(`ai-interview-notification`)의 모든 Pod가 `report.generated`를 그룹 없이 읽고, 그 사용자의 연결을 가진 Pod가 SSE `REPORT_READY`(COMPLETED)·`REPORT_FAILED`(FAILED)를 보낸다. 연결이 없으면 보내지 않고 클라이언트가 조회 API로 확인한다. `processed_events`·DLQ를 쓰지 않고, 같은 eventId가 다시 오면 화면이 SSE `id`로 거른다.
- COMPLETED이고 이메일 알림이 켜져 있으면 `notification-email` 그룹으로 한 Pod만 메일을 보낸다. 알림 서비스 전용 DB의 `processed_events`로 멱등 처리하고, 실패하면 1초 → 2초 → 4초 재시도 후 DLQ로 보낸다. 연락처가 404(탈퇴)면 보내지 않고 끝낸다.
- 같은 eventId는 한 번만 알림이 나간다(메일은 발송 직후 커밋 전에 Pod가 죽으면 드물게 한 번 더 갈 수 있다). **다른 eventId로 같은 세션의 COMPLETED를 다시 발행하면 SSE·이메일이 중복된다.**

## 7. Worker 구현 결정 (AIS-22, 3-3 문서 6장)

- **LLM 우선순위:** 꼬리질문(동기 API)을 우선한다. 채점·리포트 LLM 호출은 전체 Worker(Pod) 합계 동시 1건(`LLM_BACKGROUND_CONCURRENCY`), answer.submitted 채점은 그 세션의 다음 질문 응답(답변 `step`보다 큰 `nextStep`의 `/questions/next` 종료, 문항 순번으로 판정)이나 면접 종료(`interview.completed`)를 최대 30초 기다린 뒤 시작하고(고정 지연 없음), 리포트·리포트 워커 직접 채점은 시작 전 3초 지연한다. 모두 마지막 꼬리질문 뒤 5초가 지날 때까지 대기한다(CPU Ollama는 요청을 하나씩 처리). 리포트 계열 3초 지연은 첫 시도에만 적용한다.
- **실행 중 호출 선점(AIS-51):** 꼬리질문이 시작되면 실행 중인 채점·리포트 LLM 요청을 취소하고(Ollama도 생성 중단, 실측 확인) 꼬리질문 종료 + quiet 뒤 처음부터 다시 실행한다. 선점은 실패가 아니다(재시도·DLQ 무관, 호출 타임아웃은 시도마다 새로 잼). 남은 처리 예산 − 남은 작업 예약(남은 호출 타임아웃 합 + 남은 호출 수 × 63초) ≥ 재실행 비용 상한(꼬리질문 타임아웃 + quiet + 60초 + 호출 타임아웃: 채점 136초·리포트 196초)일 때만 선점하므로 선점 때문에 예산을 넘지 않는다. 보조 상한 호출당 3회(`LLM_BACKGROUND_MAX_PREEMPTIONS`). 한계(CPU 추론, 지연 증가, 최악 조건 5문항 이상 예산 초과는 기존 한계, Worker 간 조율 한계)는 3-3 문서 6-5 경고 패널.
- **Worker 간 게이트 공유(AIS-64):** 조율 상태는 Worker DB(PostgreSQL)로 공유한다(새 테이블·인프라 없음).
  - 동시 1건: `pg_try_advisory_lock`으로 잡는다. Pod가 죽으면 연결과 함께 풀린다.
  - 꼬리질문 시작·종료: `LISTEN/NOTIFY`로 알린다. 종료 알림이 없으면 13초 뒤 끝난 것으로 본다.
  - 세션 대기 해제: 메모리에 기록이 없으면 `interview_sessions.status`와 다음 문항 `step`으로 판단한다.
  - 인터페이스는 `GateCoordinator`이고, Worker DB 연결을 Pod당 2개 더 쓴다(연결 수는 env.md).
  - 자리 대기 상한: 처리 예산에서 뒤 작업 예약과 이번 호출 비용을 뺀 값까지만 기다린다(처리 시작 직후 채점 357초·리포트 297초). 넘으면 WARNING을 남기고 자리 없이 진행한다. 그래서 동시 1건은 보장이 아니라 목표다.
  - 조율 연결 장애: 경고를 남기고 프로세스 안 게이트로 동작하며, 2초마다 다시 연결한다. 꼬리질문은 DB 조율을 기다리지 않는다.
  - 한계: 자리 순서가 FIFO가 아니다. 새로 뜬 Pod는 진행 중인 꼬리질문 1건과 겹칠 수 있다. 자리 대기가 60초를 넘으면 같은 답변을 중복 채점할 수 있다(결과는 정상, LLM 호출 1건 낭비).
- **Ollama `num_batch=64`(AIS-51):** 취소 뒤 Ollama가 처리 중인 묶음을 마칠 때까지 멈추지 않아 묶음을 줄였다(취소 뒤 점유 9.8~13.3초 → 3.4초). 값이 다르면 모델 재로드라 모든 호출에 같은 상수.
- **대체 본질문 선행 조회(AIS-51):** `/questions/next`가 꼬리질문을 시도할 때 대체용 MAIN 후보 조회(임베딩+pgvector)를 LLM과 동시에 시작하고, 대체 확정 뒤 기존 규칙대로 고른다(꼬리질문 성공 시 취소). CPU 경합 중 대체 지연으로 13초 데드라인 503이 나던 문제 방지. 로그 `fallbackPrefetchReady`·`fallbackWaitMs`.
- **메시지당 처리 예산:** 첫 시도부터 480초가 지나면 재시도하지 않고 DLQ로 보낸다(분석 타임아웃 10분 안). 이때 `X-Retry-Count`는 실제 재시도 횟수다. 선점 재실행 시간과 동시 1건 자리 대기(예산에서 계산한 상한까지)도 예산에 포함된다. 처리 중에는 그 파티션을 일시 정지하고 poll을 계속해 `max.poll.interval.ms`를 넘기지 않는다.
- **레이스 가드 대기(3-3 문서 6-2):** 최대 60초, 2초 간격. 문항 저장은 `analysis_status = 'ANALYZING'` 조건부 갱신이라 먼저 저장한 결과만 반영된다. `totalScore`는 채점된 문항 점수 평균(소수 둘째 자리 반올림), 범주 점수·총평·강약점은 LLM이 만든다.
- **꼬리질문 호출(3-3 문서 6-5):** 타임아웃(11초)은 요청 데드라인(13초)보다 1.5초 이상 짧아야 한다(기동 시 검증). 프롬프트는 최근 문답 2개만 넣고 모범답안을 빼며 출력 128토큰 제한(AIS-50). 채점·리포트의 차례 대기 상한은 60초, 꼬리질문끼리는 선점하지 않는다.
- **점수 없는 리포트 차단(AIS-67):** 리포트 저장 전 `total_score`·`category_scores`(4개 값)·`strengths`·`weaknesses`가 비었거나, 조회한 리포트에 `total_score`가 없으면 오류로 보고 재시도·DLQ 흐름을 탄다. `report.generated`는 COMPLETED면 `reportId`·`totalScore` 필수, FAILED면 둘 다 `null`일 때만 발행한다.
- **`report.generated` 발행 정책:**
  - 처리 결과 COMPLETED(신규 생성·FAILED 복구) → COMPLETED 발행. 커밋 후 발행 실패로 재전달되면 같은 eventId로 다시 발행.
  - 처리를 시작할 때 이미 세션이 COMPLETED이고 리포트가 있던 새 이벤트(재발행) → 발행하지 않음(중복 SSE·이메일 방지).
  - `interview.completed` DLQ 훅: 세션 COMPLETED + 리포트 있음 → COMPLETED 발행(알림 누락 방지) / 세션 없음·IN_PROGRESS·리포트 없는 COMPLETED·점수 없는 리포트가 있는 COMPLETED(정상 흐름에선 생기지 않음) → 발행 안 함 / 그 외 → 세션 FAILED 전환 후 FAILED 발행(Core API 타임아웃 SSE와의 중복은 수용).
- **리포트 워커 직접 채점 실패:** 원인(LLM·DB)과 관계없이 claim한 문항을 `FAILED`로 돌려놓고 재시도한다(ANALYZING으로 남기면 재시도 때 레이스 가드가 그 문항을 다시 기다려 예산을 소모). 처리 중 취소(리밸런스 등)돼도 이번 처리에서 인수한 문항은 `FAILED`로 돌려놓는다. 인수할 때 이미 `ANALYZING`이던 문항은 다른 쪽이 채점 중일 수 있어 그대로 둔다.
- **세션이 삭제된 이벤트(AIS-87):** 회원 탈퇴로 세션이 지워졌으면 두 Consumer 모두 경고 로그를 남기고 `processed_events`만 기록한 뒤 건너뛴다(DLQ·`report.generated` 없음). 리포트 생성 중에 지워지면 저장이 실패하고 재시도에서 건너뛴다. 세션은 있는데 문항이 없으면 계약 위반으로 DLQ. 한계: 마지막 시도 도중에 탈퇴하고 그 시도가 실패하면(재시도 소진·처리 예산 초과) DLQ로 간다.
- **태그 검증 실패:** 잘못된 태그 항목만 버리고 점수·피드백은 정상 저장한다. 감정은 점수에 반영하지 않는다.
- **answer DLQ 훅:** 계약 위반이 아닌 경우에만 문항(`qaLogId` + `sessionId` 일치)을 `FAILED`로 바꾼다.

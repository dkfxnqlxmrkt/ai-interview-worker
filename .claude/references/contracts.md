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
| `scoring.requested` | Core API | `sessionId` | `ai-scoring-worker` (Worker) | `scoring.requested.dlq` |
| `scoring.finished` | **Worker** | `sessionId` | `interview-scoring-result` (Core API) | `scoring.finished.dlq` |
| `report.requested` | Core API | `sessionId` | `ai-report-worker` (Worker) | `report.requested.dlq` |
| `report.finished` | **Worker** | `sessionId` | `interview-report-result` (Core API) | `report.finished.dlq` |

- Worker는 `user.withdrawn`(회원 탈퇴)을 읽지 않는다. 면접 기록은 Core API가 이 이벤트를 받아 지운다(3-3 문서 3-1). 사용자 알림(`report.generated`)도 Core API가 결과를 저장한 뒤 발행한다.
- 위 토픽은 Core API가 선언한다(파티션 3, 복제 1). **Worker는 토픽을 만들지 않고 자동 생성에 의존하지 않는다.**
- DLQ 이름은 `<원본>.dlq`, 원본과 **같은 파티션**에 적재한다.
- 파티션이 3개이므로 Worker Pod는 3개까지만 병렬 소비 효과가 있다. (4-3 문서 k6 시나리오 2)

### 헤더·직렬화

| 헤더 | 값 |
| --- | --- |
| `X-Trace-Id` | 발행 시점 traceId. Consumer는 `contextvars`에 바인딩 |
| `X-Event-Id` | 본문 `eventId`와 같은 UUID |
| `X-Retry-Count` | 원본 발행 `0`. 재시도를 모두 실패해 DLQ에 적재할 때 `3`. 블로킹 재시도 중에는 바꾸지 않음. DLQ에서 재처리(Replay)할 때는 `0`으로 다시 발행 |

- 헤더와 본문의 `eventId`·`traceId`는 항상 같아야 한다. 비즈니스 로직은 **본문** 값을 쓴다. 헤더는 추적용.
- 본문 `traceId`도 `^[A-Za-z0-9-]{1,64}$` 형식이다. 어기면 계약 위반으로 재시도 없이 DLQ. (4-2 문서 1-1, AIS-68)
- 키는 문자열, 값은 UTF-8 JSON. `__TypeId__` 같은 타입 헤더는 없다.
- `occurredAt`은 오프셋 포함 ISO-8601(`+09:00`).
- `eventId`: 결과 이벤트는 (요청 `eventId`, `status`)로 결정적 UUID(uuid5)를 만든다. 같은 요청을 다시 처리해도 eventId가 같아 Core API가 중복을 거른다.
- 이메일 등 개인정보를 이벤트에 넣지 않는다. 필요한 서비스가 계정의 내부 API(3-2 문서 4장)로 조회한다.

### 이벤트 본문 (3-3 문서 7장)

Worker가 요청에 담긴 값만으로 채점·리포트를 계산해 결과를 이벤트로 돌려준다. 본문 원본은 backend `contracts/events/`의 JSON Schema다. 공통 봉투: `{ eventId, traceId, eventType, occurredAt, payload }`

| eventType | payload |
| --- | --- |
| `SCORING_REQUESTED` | `sessionId, qaLogId, occupation, experience, questionText, answerText, knowledgeId`(근거가 없으면 `null`) |
| `SCORING_FINISHED` | `sessionId, qaLogId, requestId, status, score, feedback, summary, intents, emotions` |
| `REPORT_REQUESTED` | `sessionId, occupation, experience, items[step, questionType, questionText, answerText, score, feedback], intentCounts, emotionCounts` |
| `REPORT_FINISHED` | `sessionId, requestId, status, categoryScores, overallFeedback, strengths, weaknesses` (총점은 Core API가 계산) |

- `status`는 `COMPLETED`/`FAILED`이고 `FAILED`면 결과 값이 모두 `null`이다. `requestId`는 요청의 `eventId`, `traceId`는 요청의 값이다.
- **처리 상태를 저장하지 않는다.** 면접 DB에 접속하지 않으며, 같은 요청이 두 번 오면 다시 계산하고 Core API가 거른다. 모범 답안만 `knowledgeId`로 Worker DB에서 읽는다(`null`이거나 행이 없으면 모범 답안 없이 채점, 접속 실패는 재시도).
- **Retry·DLQ:** 실패하면 `1초 → 2초 → 4초` 간격으로 최대 3회 재시도하고, 그래도 실패하거나 처리 예산(480초)을 넘으면 요청을 `*.dlq`에 넣고 `FAILED` 결과를 보낸다. 역직렬화 실패·계약 위반은 **재시도 없이** DLQ에만 넣는다(번호를 믿을 수 없어 결과를 보내지 않는다). DLQ 적재 시 `traceId`·`dlqTopic`을 포함한 `ERROR` JSON 로그.
- **결과 발행이 확인된 뒤에만 오프셋을 커밋한다.** Producer는 `acks=all`, `enable.idempotence=true`다. 발행이 실패하면 계산한 결과를 들고 발행만 다시 시도한다(1초부터 최대 30초 간격, 포기하지 않음). 발행 대기는 처리 예산에 넣지 않는다. 종료·리밸런스 때는 커밋하지 않고 끝내며, 다음 소유자가 처음부터 다시 처리한다.
- Core API는 다음 질문이 저장된 뒤에 채점을 요청한다. 그래서 채점은 시작 전 고정 지연이 없고, 리포트는 3초 지연한다(6장).

### 결과 값

- `score`와 `categoryScores`의 네 값(`expertise`·`logic`·`communication`·`attitude`)은 0~100이다. `score`는 소수 둘째 자리까지다. 범위 밖이면 발행하지 않고 재시도한다.
- `intents`·`emotions`(3-3 문서 6-6, AIS-46): AI Hub 라벨링 데이터의 `answer.intent`·`answer.emotion`과 같은 형식의 배열. 채점 때 함께 만들며, 태깅할 문장이 없으면 `[]`.

```json
[{"text": "답변 원문에서 그대로 자른 문장", "expression": "", "category": "personality"}]
```

- `text`: 답변 원문의 문장 그대로. Worker가 답변을 문장으로 나눠 번호를 붙이고, LLM은 번호와 category만 고른다(범위 밖 번호·허용 밖 category는 버림).
- `expression`: 세부 코드는 정의 문서가 없어 항상 `""`.
- `category` 허용 값
  - intent: `technology`·`attitude`(실무·직무 면접), `background`·`personality`·`etc`(인성 면접)
  - emotion: `positive`·`negative`·`neutral`
- 활용: intent는 문항 피드백(지식 행 `intent_category`와 비교)과 종합 리포트 집계, emotion은 종합 리포트 집계에만 쓴다.

---

## 3. DB (2-1 문서 5-6, 3-1 문서 14-2)

Worker는 전용 DB `ai_interview_worker`(`WORKER_DB_*`)에만 접속하고 **아무 행도 쓰지 않는다.** 하는 일은 지식 읽기와 LLM 게이트 조율(advisory lock, `LISTEN/NOTIFY`)뿐이다. 면접 DB(`ai_interview`)는 Core API가 결과 이벤트를 받아 쓴다. 설정에 면접 DB 이름을 넣으면 앱과 Alembic 모두 시작하지 않는다.

```sql
interview_knowledge (idx, occupation, experience, intent_category, question_text, ideal_answer,
                     answer_summary, embedding vector(768))  -- HNSW vector_cosine_ops
```

- 스키마 원본은 이 레포의 Alembic(`migrations/`)이고, 데이터는 data-pipeline이 넣는다.
- 면접 문항이 `idx`를 저장하므로 번호를 다시 쓰지 않는다. 요청의 `knowledgeId`는 이 번호의 논리 참조다(DB가 달라 FK가 없다). `null`이거나 없는 번호면 모범 답안 없이 채점하고, 접속 실패는 재시도한다.
- 결과를 받은 뒤의 상태 전이(문항·세션 `COMPLETED`/`FAILED`), 재분석, 분석 타임아웃은 Core API 몫이다(3-3 문서 4장). 분석 타임아웃이 10분이라 메시지 처리 예산을 480초로 둔다.

### 임베딩

- `interview_knowledge.embedding`은 `ai-interview-data-pipeline`이 `jhgan/ko-sroberta-multitask`(768차원, `normalize_embeddings=True`)로 만들었다. **질의 임베딩도 같은 모델·정규화로 만든다.** 다른 모델로 바꾸면 지식 베이스 재적재가 필요하다.
- 유사도는 코사인 거리(`<=>`), 직군·경력 메타데이터 필터를 함께 건다. 목표 `p95 < 50ms` (4-3 문서).

---

## 4. 로그 (4-2 문서 1장)

- `python-json-logger`로 stdout JSON 한 줄 로그. 필드:
  ```json
  {"timestamp": "2026-12-03T12:15:00.123+09:00", "level": "ERROR", "service": "ai-worker",
   "traceId": "9f8e7d6c5b4a3210", "sessionId": 1024, "dlqTopic": "scoring.requested.dlq",
   "message": "..."}
  ```
- `traceId`는 HTTP `X-Trace-Id` 또는 Kafka 헤더에서 꺼내 `contextvars`로 모든 로그에 붙인다.
- `dlqTopic` 필드가 있으면 Logstash가 `dlq_error` 태그를 붙인다 → DLQ 적재 로그에만 넣는다.
- CI(4-2 문서 2장): `develop` 대상 PR은 테스트 워크플로(`test`, 필수 체크)만 돈다(AIS-65). `develop` push는 테스트 뒤 GHCR에 이미지를 올려 로컬 k3d에 자동 배포한다(AIS-73). `main` push는 배포 워크플로(테스트 → GHCR 이미지 → gitops `k8s/overlays/prod` 태그 PR, AIS-29).

## 5. 테스트 기준 (4-3 문서)

- `pytest` + `httpx`: pgvector RAG 검색 결과 매핑, **LLM JSON 파싱 실패 시 예외 처리** 검증
- DLQ: LLM 504 타임아웃 모킹 시 3회 재시도 후 `*.dlq` 격리 (Testcontainers Kafka)
- AIS-21 DoD: 직전 문항이 `FOLLOW_UP`이면 `MAIN` 반환 테스트
- 레포 간 계약 테스트(4-3 문서 1-1, AIS-31): `pytest` + `jsonschema`로 질문 API 응답·오류 응답, 요청 예시 수용, 발행하는 `scoring.finished`·`report.finished`(COMPLETED·FAILED)를 스키마로 검증하고 backend 예시 이벤트를 Consumer가 파싱하는지 본다. 음성 확인(필수 필드 누락·타입 변경·추가 필드는 실패)도 한다. CI는 backend `develop`의 계약 폴더를 읽고, 없으면 실패한다(건너뛰지 않음).
- 강제 오류 → 3회 재시도 → DLQ → `FAILED` 결과, 결과 발행 장애·재기동 때 유실 없음 (Testcontainers Kafka)

## 6. Worker 구현 결정 (3-3 문서 6장)

- **LLM 우선순위:** 꼬리질문(동기 API)을 우선한다. 채점·리포트 LLM 호출은 전체 Worker(Pod) 합계 동시 1건(`LLM_BACKGROUND_CONCURRENCY`), 채점은 고정 지연 없이 시작하고 리포트는 시작 전 3초 지연한다. 둘 다 마지막 꼬리질문 뒤 5초가 지날 때까지 대기한다(CPU Ollama는 요청을 하나씩 처리). 3초 지연은 첫 시도에만 적용한다.
- **실행 중 호출 선점(AIS-51):** 꼬리질문이 시작되면 실행 중인 채점·리포트 LLM 요청을 취소하고(Ollama도 생성 중단, 실측 확인) 꼬리질문 종료 + quiet 뒤 처음부터 다시 실행한다. 선점은 실패가 아니다(재시도·DLQ 무관, 호출 타임아웃은 시도마다 새로 잼). 남은 처리 예산 ≥ 재실행 비용 상한(꼬리질문 타임아웃 + quiet + 60초 + 호출 타임아웃: 채점 136초·리포트 196초)일 때만 선점하므로 선점 때문에 예산을 넘지 않는다. 보조 상한 호출당 3회(`LLM_BACKGROUND_MAX_PREEMPTIONS`). 한계(CPU 추론, 지연 증가, Worker 간 조율 한계)는 3-3 문서 6-5 경고 패널.
- **Worker 간 게이트 공유(AIS-64):** 조율 상태는 Worker DB(PostgreSQL)로 공유한다(새 테이블·인프라 없음).
  - 동시 1건: `pg_try_advisory_lock`으로 잡는다. Pod가 죽으면 연결과 함께 풀린다.
  - 꼬리질문 시작·종료: `LISTEN/NOTIFY`로 알린다. 종료 알림이 없으면 13초 뒤 끝난 것으로 본다.
  - 인터페이스는 `GateCoordinator`이고, Worker DB 연결을 Pod당 2개 더 쓴다(연결 수는 env.md).
  - 자리 대기 상한: 처리 예산에서 이번 호출 비용을 뺀 값까지만 기다린다(처리 시작 직후 채점 357초·리포트 297초). 넘으면 WARNING을 남기고 자리 없이 진행한다. 그래서 동시 1건은 보장이 아니라 목표다.
  - 조율 연결 장애: 경고를 남기고 프로세스 안 게이트로 동작하며, 2초마다 다시 연결한다. 꼬리질문은 DB 조율을 기다리지 않는다.
  - 한계: 자리 순서가 FIFO가 아니다. 새로 뜬 Pod는 진행 중인 꼬리질문 1건과 겹칠 수 있다.
- **Ollama `num_batch=64`(AIS-51):** 취소 뒤 Ollama가 처리 중인 묶음을 마칠 때까지 멈추지 않아 묶음을 줄였다(취소 뒤 점유 9.8~13.3초 → 3.4초). 값이 다르면 모델 재로드라 모든 호출에 같은 상수.
- **대체 본질문 선행 조회(AIS-51):** `/questions/next`가 꼬리질문을 시도할 때 대체용 MAIN 후보 조회(임베딩+pgvector)를 LLM과 동시에 시작하고, 대체 확정 뒤 기존 규칙대로 고른다(꼬리질문 성공 시 취소). CPU 경합 중 대체 지연으로 13초 데드라인 503이 나던 문제 방지. 로그 `fallbackPrefetchReady`·`fallbackWaitMs`.
- **메시지당 처리 예산:** 첫 시도부터 480초가 지나면 재시도하지 않고 DLQ로 보낸다(분석 타임아웃 10분 안). 이때 `X-Retry-Count`는 실제 재시도 횟수다. 선점 재실행 시간과 동시 1건 자리 대기(예산에서 계산한 상한까지)도 예산에 포함된다. 처리 중에는 그 파티션을 일시 정지하고 poll을 계속해 `max.poll.interval.ms`를 넘기지 않는다.
- **꼬리질문 호출(3-3 문서 6-5):** 타임아웃(11초)은 요청 데드라인(13초)보다 1.5초 이상 짧아야 한다(기동 시 검증). 프롬프트는 최근 문답 2개만 넣고 모범답안을 빼며 출력 128토큰 제한(AIS-50). 채점·리포트의 차례 대기 상한은 60초, 꼬리질문끼리는 선점하지 않는다.
- **태그 검증 실패:** 잘못된 태그 항목만 버리고 점수·피드백은 그대로 돌려준다. 감정은 점수에 반영하지 않는다.

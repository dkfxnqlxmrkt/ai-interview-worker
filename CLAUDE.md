# CLAUDE.md

AI 면접 시스템의 AI Worker(FastAPI) 레포지토리. Core API(Spring Boot)가 동기로 호출하는 질문 생성 API와, Kafka로 받는 채점·종합 리포트 생성을 담당한다. (멀티레포 구성: `ai-interview-backend`, `ai-interview-data-pipeline`, `ai-interview-infra`는 같은 상위 디렉터리에 있다)

## 역할

| 구분 | 내용 |
| --- | --- |
| 동기 API | `POST /ai/v1/questions/first`, `/next` — pgvector RAG로 본질문 선택, LLM으로 꼬리질문 생성 |
| `answer.submitted` 소비 | 문항별 채점·피드백 → `interview_qa_logs` 분석 필드 저장 |
| `interview.completed` 소비 | 레이스 가드 → 종합 리포트 저장, 세션 `COMPLETED` → `report.generated` 발행 |
| 장애 처리 | 1s→2s→4s 3회 재시도 후 `<토픽>.dlq`, `processed_events` 멱등성 |

**계약(API·이벤트·DB 쓰기 책임·로그 형식)은 [.claude/references/contracts.md](.claude/references/contracts.md)에 정리돼 있다.** 코드를 쓰기 전에 해당 절을 읽는다. 원본은 Confluence AIS 스페이스이며, 둘이 다르면 Confluence를 따르고 `/spec-sync`로 요약을 갱신한다.

## 기술 스택

- Python 3.13, FastAPI, Pydantic v2 / pydantic-settings, uvicorn
- 패키지 관리: `pip` + `pyproject.toml` (venv `.venv`)
- DB: PostgreSQL + pgvector, **psycopg3 async(`AsyncConnectionPool`) + raw SQL** (ORM 없음). `localhost:5432` (`ai-interview-infra` docker compose)
- Kafka (`localhost:9092`, KRaft 단일 브로커), 클라이언트 `aiokafka` (수동 오프셋 커밋, 멱등 Producer)
- 임베딩: `sentence-transformers` `jhgan/ko-sroberta-multitask` (768차원, data-pipeline과 같은 모델), CPU torch
- LLM: `LLMAdapter` 프로토콜. 기본 구현 Ollama(`qwen2.5:3b`, `/api/chat` + JSON Schema `format`), 테스트용 `FakeLLMAdapter`
- 로그: `python-json-logger` stdout JSON, `contextvars` traceId
- 테스트: `pytest`, `pytest-asyncio`, `httpx`(ASGITransport), Testcontainers(PostgreSQL·Kafka)
- 포맷·린트: Ruff

## 주요 명령어

```bash
python3.13 -m venv .venv && source .venv/bin/activate
pip install torch --index-url https://download.pytorch.org/whl/cpu   # CPU torch 먼저 (CUDA 휠 방지)
pip install -e ".[dev]"                     # 의존성 (pyproject.toml)
uvicorn app.main:app --reload --port 8000   # 로컬 실행 (backend AI_WORKER_BASE_URL 기본값이 :8000)
pytest                                      # 전체 테스트 (llm 마커 제외)
pytest tests/unit                           # 단위 테스트만 (Docker 불필요)
pytest -m integration                       # Testcontainers 통합 테스트만
pytest -m llm                               # 실제 Ollama 호출 테스트 (Ollama 실행 필요)
pytest -k <이름>                             # 단일 테스트
ruff format . && ruff check --fix .         # 포맷·린트
```

- 통합 테스트는 Docker가 실행 중이어야 한다. (Testcontainers가 `pgvector/pgvector:pg17`·`apache/kafka:3.8.0`을 띄운다 — backend와 같은 이미지)
- 통합 테스트 DB 스키마는 backend의 Flyway SQL(`../ai-interview-backend/src/main/resources/db/migration/V*.sql`)을 순서대로 적용해 만든다. 스키마를 직접 정의하지 않는다.
- 단위 테스트에서 LLM·임베딩 모델은 가짜 구현(fake)으로 바꾼다. 실제 LLM을 호출하는 테스트는 기본 실행에서 빼고 마커로 분리한다.
- 로컬 실행 환경변수는 아래 "환경변수" 절의 키를 쓴다. 앱은 로컬 실행 편의를 위해 `.env`를 읽지만, Claude는 `.env`를 읽지 않고(권한 규칙으로 차단) 커밋하지 않는다.
- 로컬 LLM: `ollama pull qwen2.5:3b` 후 `ollama serve`. Ollama 없이 띄우려면 `LLM_PROVIDER=fake`.

## 환경변수

| 키 | 기본값 | 설명 |
| --- | --- | --- |
| `DB_HOST` `DB_PORT` `DB_NAME` `DB_USER` | `localhost` `5432` `ai_interview` `ai_interview` | data-pipeline과 같은 키 |
| `DB_PASSWORD` | (필수) | 없으면 기동 시 설정 단계에서 실패 |
| `EMBEDDING_MODEL_NAME` | `jhgan/ko-sroberta-multitask` | 지식 베이스 적재 모델과 같아야 한다 |
| `LLM_PROVIDER` | `ollama` | `ollama` \| `fake` |
| `OLLAMA_BASE_URL` | `http://localhost:11434` | |
| `LLM_MODEL` | `qwen2.5:3b` | |
| `LLM_TIMEOUT_SECONDS` | `8` | 꼬리질문(동기 API) LLM 타임아웃. Core API 응답 타임아웃(15초)보다 작아야 한다 (0 < x < 15) |
| `LLM_EVALUATION_TIMEOUT_SECONDS` | `60` | 답변 채점(비동기) LLM 타임아웃 |
| `LLM_KEEP_ALIVE` | `30m` | Ollama 모델 메모리 유지 시간 (유휴 후 재로딩 방지) |
| `RAG_CANDIDATE_LIMIT` | `10` | 본질문 유사도 후보 수 |
| `DB_POOL_TIMEOUT_SECONDS` | `3` | 풀에서 커넥션을 기다리는 최대 시간 |
| `DB_STATEMENT_TIMEOUT_MS` | `2000` | 쿼리 1건 최대 실행 시간 (`statement_timeout`) |
| `REQUEST_DEADLINE_SECONDS` | `13` | 질문 API 요청 전체 데드라인 (15초 미만) |
| `LLM_REPORT_TIMEOUT_SECONDS` | `120` | 종합 리포트(비동기) LLM 타임아웃 |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | |
| `KAFKA_CONSUMERS_ENABLED` | `true` | `false`면 Consumer·Producer를 띄우지 않음 (질문 API만 실행) |
| `KAFKA_ANSWER_CONSUMER_GROUP` `KAFKA_REPORT_CONSUMER_GROUP` | `ai-answer-analyzer` `ai-report-generator` | 계약 값. 바꾸지 않는다 |
| `KAFKA_RETRY_INITIAL_SECONDS` `KAFKA_RETRY_MULTIPLIER` `KAFKA_RETRY_MAX_ATTEMPTS` | `1` `2` `3` | 1s→2s→4s 재시도 후 `<토픽>.dlq` |
| `KAFKA_MAX_POLL_INTERVAL_MS` | `900000` | 리포트 생성이 몇 분 걸릴 수 있어 기본(5분)보다 길게 |
| `REPORT_PENDING_WAIT_SECONDS` `REPORT_PENDING_POLL_SECONDS` | `60` `2` | 레이스 가드 대기 최대 시간·확인 간격 |
| `KAFKA_MESSAGE_BUDGET_SECONDS` | `480` | 메시지당 처리 예산. 넘으면 재시도 없이 DLQ (분석 타임아웃 10분 안) |
| `LLM_BACKGROUND_CONCURRENCY` | `1` | 채점·리포트 LLM 동시 호출 수 (프로세스당) |
| `LLM_BACKGROUND_DELAY_SECONDS` `LLM_BACKGROUND_QUIET_SECONDS` | `3` `5` | 꼬리질문 우선: 백그라운드 호출 시작 지연, 마지막 꼬리질문 뒤 대기 |
| `LOG_LEVEL` | `INFO` | |

새 설정은 `app/core/config.py`의 `Settings`와 이 표에 함께 추가한다.

## 프로젝트 구조

```
app/
  main.py            # FastAPI 앱, lifespan에서 Consumer 시작·종료
  api/               # /ai/v1/questions 라우터, 요청·응답 스키마(계약 그대로), 에러 응답
  questions/         # 질문 선택 규칙(policy, 순수 로직)과 QuestionService
  rag/               # 임베딩, pgvector 검색 (base.py: 인터페이스)
  llm/               # LLM Adapter 인터페이스(base.py)·구현, 프롬프트 템플릿, 응답 JSON 파싱
  consumers/         # answer.submitted, interview.completed Consumer, 재시도·DLQ, 멱등성
  scoring/           # 문항 채점·종합 리포트 생성 (Consumer와 분리해 단위 테스트)
  db/                # 커넥션 풀(pool.py), 리포지토리(Worker 쓰기 책임 범위만)
  core/              # 설정(pydantic-settings), JSON 로깅, traceId contextvars
tests/unit/  tests/integration/
```

## 개발 규칙

### 계약
- 내부 API 요청·응답 필드 이름·타입을 바꾸지 않는다. Core API는 계약과 다른 응답을 `503`으로 처리한다. 계약 변경이 필요하면 코드보다 Confluence 3-2 문서와 backend를 먼저 맞춘다.
- `/questions/next`: `qaHistory` 마지막이 `FOLLOW_UP`이면 반드시 `MAIN`. 꼬리질문의 `knowledgeId`는 직전 본질문의 값.
- 동기 API는 15초 안에 응답한다(Core API 응답 타임아웃). LLM 호출에는 그보다 짧은 타임아웃을 건다.
- LLM 출력은 Pydantic 모델로 검증한다. 파싱 실패는 명시적인 예외로 바꾸고, 점수는 0~100 범위로 검증한다.

### DB
- 스키마는 backend Flyway가 원본이다. 이 레포에서 DDL·마이그레이션(Alembic 등)을 만들지 않는다. (`protect-schema` 훅이 차단)
- Worker는 contracts.md 3장 "Worker가 쓰는 것"의 컬럼만 쓴다. Core API 소유 컬럼(`answer_text`, `finished_at`, `SKIPPED` 처리 등)은 읽기만 한다.
- 상태 변경은 조건부 갱신(`UPDATE ... WHERE status = :expected`)으로 하고 갱신 행 수를 확인한다.
- `knowledge_idx`는 FK가 없다. 참조하는 지식 행이 없어도 실패하지 않는다.

### Kafka
- 토픽을 만들지 않는다(Core API가 선언). Consumer Group은 `ai-answer-analyzer`, `ai-report-generator`.
- 처리 순서: `processed_events` INSERT(같은 트랜잭션, 0행이면 건너뜀) → 비즈니스 로직 → 커밋 → `report.generated` 발행 → 오프셋 커밋.
- 오프셋은 처리(또는 DLQ 적재)가 끝난 뒤 수동 커밋한다. 자동 커밋을 쓰지 않는다.
- 재시도는 `1s → 2s → 4s` 최대 3회, 그 뒤 `<토픽>.dlq`(같은 파티션, `X-Retry-Count: 3`). 역직렬화·계약 위반은 재시도 없이 DLQ.
- 멱등성 판단은 본문 `eventId`로 한다. 헤더는 추적용이다.
- `report.generated` 발행 시 키는 `userId`, 헤더 `X-Trace-Id`·`X-Event-Id`·`X-Retry-Count: 0`, `occurredAt`은 `+09:00` ISO-8601.

### LLM 호출
- LLM 어댑터는 `create_llm_adapter`로 만든 뒤 반드시 `wrap_with_priority`로 감싸 **한 인스턴스**를 질문 서비스와 Kafka 런타임이 함께 쓴다(`app/main.py`). 감싸지 않으면 꼬리질문 우선 게이트가 적용되지 않아 채점 중 꼬리질문이 8초를 넘긴다.
- 꼬리질문은 동기(8s), 채점·리포트는 비동기(60s·120s, 프로세스당 동시 1건)다.

### 로그·보안
- 모든 로그는 JSON 한 줄, `service: "ai-worker"`, `traceId` 포함. `dlqTopic` 필드는 DLQ 적재 로그에만 넣는다.
- 답변 원문·LLM 프롬프트 전문·개인정보를 INFO 로그에 남기지 않는다. 필요하면 길이·ID만 남긴다.
- API Key·비밀번호는 환경변수로 주입한다. Claude는 `.env`를 읽지 않고, `.env`는 커밋하지 않는다.

## 서브에이전트 작업 방식

메인 세션은 **조율자**다. 이슈를 이해하고 계획을 세우고, 구현·테스트·리뷰는 아래 서브에이전트에 맡긴 뒤 결과를 확인·통합한다. 전체 흐름은 `/implement AIS-n` 스킬에 정의돼 있다.

| 에이전트 | 담당 | 쓰기 |
| --- | --- | --- |
| `rag-llm-engineer` | `app/api`, `app/questions`, `app/rag`, `app/llm`, `app/core` — 질문 API, pgvector 검색, LLM Adapter·프롬프트 (AIS-21) | O |
| `kafka-consumer-engineer` | `app/consumers`, `app/scoring`, `app/db` — Consumer, 재시도·DLQ, 멱등성, 레이스 가드 (AIS-22) | O |
| `test-engineer` | `tests/` — pytest 단위·통합 테스트 작성·실행, 실패 원인 보고 | `tests/`만 |
| `contract-reviewer` | 변경을 contracts.md·Confluence와 대조해 계약 위반·쓰기 책임 위반·정합성 버그 보고 | X (읽기 전용) |

- 서브에이전트는 진행 출력·보고를 모두 한국어로 한다. (각 에이전트 정의의 "언어" 절)
- 서브에이전트는 이 대화를 보지 못한다. 위임할 때 이슈 키, 작업 범위(파일·함수), 완료 기준, 관련 contracts.md 절, 이미 정한 결정을 프롬프트에 적는다.
- 쓰기 에이전트를 동시에 돌릴 때는 담당 디렉터리가 겹치지 않게 나눈다. 겹치면 순서대로 실행한다. (공유 파일 `app/core/*`, `pyproject.toml`은 메인 세션 또는 한 에이전트만 고친다)
- 서브에이전트는 커밋·푸시·Jira 변경을 하지 않는다. 그건 메인 세션이 스킬(`/commit`, `/pr`, `/finish`)로 한다.
- 서브에이전트의 보고를 그대로 믿지 않는다. 테스트 통과 주장은 메인 세션이 `pytest`로 다시 확인한다.
- 작은 수정(한두 파일, 계약 무관)은 위임하지 않고 메인 세션이 직접 한다.

## Git 워크플로

Git 규칙은 아래 문서를 따른다. (규칙 원본은 Confluence, 레포 내 요약은 CONTRIBUTING.md — 이 파일에 중복 작성하지 않는다.)

@CONTRIBUTING.md

Claude Code 작업 시 추가 사항:

- 커밋은 `git commit -m`/`-F`로 작성하므로 `.gitmessage.txt` 템플릿이 적용되지 않는다. Commit Convention의 body/footer 형식을 직접 따른다.
- `commit-msg` 훅에서 커밋이 거부되면 메시지를 고쳐 다시 커밋한다. `--no-verify`로 우회하지 않는다.
- `gh pr create`는 PR 템플릿을 자동 적용하지 않으므로 템플릿 항목을 직접 채운다. → `/pr` 스킬 사용
- 작업 사이클 스킬: `/start AIS-n` → `/implement AIS-n`(서브에이전트 구현) → `/commit` → `/pr` → `/finish`
- Python 파일을 수정하면 PostToolUse 훅이 해당 파일에 `ruff format`·`ruff check --fix`를 적용한다. 훅이 남은 린트 오류를 보고하면 그 위치를 고친다.
- 훅이 파일을 다시 쓰므로, 같은 파일을 이어서 수정할 때는 최신 내용을 다시 읽고 수정한다.

## 이슈 관리

- Jira 프로젝트 / Confluence 스페이스: **AIS (AI 면접 시스템)** 만 참고한다.
- 이 레포의 에픽은 AIS-13(개인 레이블 `ai-worker`), 하위 작업 AIS-21(FastAPI·RAG·LLM Adapter) → AIS-22(Kafka Consumer·DLQ·레이스 가드). 계약·통합 테스트는 AIS-31.

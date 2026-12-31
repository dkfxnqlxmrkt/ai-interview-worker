# CLAUDE.md

AI 면접 시스템의 AI Worker(FastAPI) 레포지토리. Core API(Spring Boot)가 동기로 호출하는 질문 생성 API와, Kafka로 받는 채점·종합 리포트 생성을 담당한다. 멀티레포 구성·의존 관계는 워크스페이스 `CLAUDE.md`(`../CLAUDE.md`) 참고.

## 역할

| 구분 | 내용 |
| --- | --- |
| 동기 API | `POST /ai/v1/questions/first`, `/next` — pgvector RAG로 본질문 선택, LLM으로 꼬리질문 생성 |
| `answer.submitted` 소비 | 문항별 채점·피드백 → `interview_qa_logs` 분석 필드 저장 |
| `interview.completed` 소비 | 레이스 가드 → 종합 리포트 저장, 세션 `COMPLETED` → `report.generated` 발행 |
| `scoring.requested`·`report.requested` 소비 | 새 흐름(AIS-106). 요청에 담긴 값만으로 계산해 `scoring.finished`·`report.finished`로 돌려준다. 면접 DB를 쓰지 않는다. Core API가 켜기 전에는 요청이 오지 않으며, 옛 두 처리는 AIS-107에서 지운다 |
| 장애 처리 | 1s→2s→4s 3회 재시도 후 `<토픽>.dlq`, `processed_events` 멱등성 |
| 상태 확인 | `GET /health`(liveness, `llmProvider`), `GET /health/llm`(LLM 접속 가능 여부). 모드별 기동은 [docs/e2e-llm-modes.md](docs/e2e-llm-modes.md) |

**계약(API·이벤트·DB 쓰기 책임·로그 형식)은 [.claude/references/contracts.md](.claude/references/contracts.md)에 정리돼 있다.** 코드를 쓰기 전에 해당 절을 읽는다. 원본은 Confluence AIS 스페이스이며, 둘이 다르면 Confluence를 따르고 `/spec-sync`로 요약을 갱신한다.

## 기술 스택

- Python 3.13, FastAPI, Pydantic v2 / pydantic-settings, uvicorn
- 패키지 관리: `pip` + `pyproject.toml`(하한) + `constraints.txt`(간접 의존성까지 고정 버전, 로컬·CI·이미지 공용) (venv `.venv`)
- DB: PostgreSQL + pgvector, **psycopg3 async(`AsyncConnectionPool`) + raw SQL** (ORM 없음). `localhost:5432` (`ai-interview-infra` docker compose). DB는 둘이다: 면접 DB(`DB_*`)와 Worker 전용 DB(`WORKER_DB_*`, 지식·LLM 게이트 조율, 스키마는 Alembic)
- Kafka (`localhost:9092`, KRaft 단일 브로커), 클라이언트 `aiokafka` (수동 오프셋 커밋, 멱등 Producer)
- 임베딩: `sentence-transformers` `jhgan/ko-sroberta-multitask` (768차원, data-pipeline과 같은 모델), CPU torch
- LLM: `LLMAdapter` 프로토콜. 기본 구현 Ollama(`qwen2.5:3b`, `/api/chat` + JSON Schema `format`), 테스트용 `FakeLLMAdapter`
- 로그: `python-json-logger` stdout JSON, `contextvars` traceId
- 테스트: `pytest`, `pytest-asyncio`, `httpx`(ASGITransport), Testcontainers(PostgreSQL·Kafka)
- 포맷·린트: Ruff

## 주요 명령어

```bash
python3.13 -m venv .venv && source .venv/bin/activate
pip install -c constraints.txt torch --index-url https://download.pytorch.org/whl/cpu   # CPU torch 먼저 (CUDA 휠 방지)
pip install -c constraints.txt -e ".[dev]"  # 의존성 (pyproject.toml, 버전은 constraints.txt)
uvicorn app.main:app --reload --port 8000   # 로컬 실행 (backend AI_WORKER_BASE_URL 기본값이 :8000)
pytest                                      # 전체 테스트 (llm 마커 제외)
pytest tests/unit                           # 단위 테스트만 (Docker 불필요)
pytest -m integration                       # Testcontainers 통합 테스트만
pytest -m llm                               # 실제 Ollama 호출 테스트 (Ollama 실행 필요)
pytest -k <이름>                             # 단일 테스트
ruff format . && ruff check --fix .         # 포맷·린트
alembic upgrade head                        # Worker 전용 DB 마이그레이션 (WORKER_DB_NAME 필수, 없으면 거부)
docker build -t ai-interview-worker:local . # 컨테이너 이미지 (실행·환경변수·측정값: docs/docker.md)
```

- `-s`, `-v`, `--log-cli-level`은 원인 분석에 필요할 때만 쓴다.
- 통합 테스트는 Docker가 실행 중이어야 한다. (Testcontainers가 `pgvector/pgvector:pg17`·`apache/kafka:3.8.0`을 띄운다 — backend와 같은 이미지)
- 통합 테스트는 DB를 둘로 나눈다. 면접 DB(`postgres`·`pool`)는 backend의 Flyway SQL(`../ai-interview-backend/src/main/resources/db/migration/V*.sql`)을 순서대로 적용해 만들고, Worker DB(`worker_db`·`worker_pool`)는 이 레포의 Alembic으로 만든다. 지식 시드는 Worker DB에만 넣는다(면접 DB의 옛 `interview_knowledge`는 비워 둔다).
- 단위 테스트에서 LLM·임베딩 모델은 가짜 구현(fake)으로 바꾼다. 실제 LLM을 호출하는 테스트는 기본 실행에서 빼고 마커로 분리한다.
- 로컬 비밀값은 infra `.env`(`../ai-interview-infra/.env`, 키 목록은 infra `.env.example`) 하나를 채우면 된다. 앱은 레포 루트에서 실행할 때 이 파일을 읽는다. 레포 `.env`는 infra 값을 덮어쓸 때만 만든다. 우선순위: 환경변수 > 레포 `.env` > infra `.env`. Claude는 `.env`를 읽지 않고(권한 규칙으로 차단, 키 목록인 `.env.example`은 읽을 수 있다) 커밋하지 않는다.
- 테스트는 env 파일을 읽지 않는다(`tests/conftest.py`). 개발자 PC의 `.env`가 테스트 결과를 바꾸지 않는다.
- 로컬 LLM: `ollama pull qwen2.5:3b` 후 `ollama serve`. Ollama 없이 띄우려면 `LLM_PROVIDER=fake`.

## 검증 명령

커밋·PR 전에 돌린다. venv가 활성화돼 있지 않으면 `.venv/bin/` 접두어를 붙인다.

```bash
ruff format --check . && ruff check .   # 포맷 검사·린트 (타입 검사·빌드 단계는 없다)
pytest                                  # 전체 테스트 (llm 마커 제외, 통합 테스트는 Docker 필요)
pytest tests/unit                       # Docker가 없을 때: 단위 테스트만
```

- Python 코드 변경이 없으면(문서·`.claude/` 설정만) `ruff check .`만 돌린다.
- 통합 테스트는 Docker가 실행 중이어야 한다. Docker 없이 단위 테스트만 돌렸으면 PR 본문에 그렇게 적는다.
- **CI**(GitHub Actions, `.github/workflows/ci.yml`): `develop` 대상 PR과 `develop` push마다 위 명령(`ruff format --check`·`ruff check`·`pytest`, 통합 테스트 포함)을 돌린다. 체크 이름은 `test`이고 `develop` 브랜치 보호의 필수 체크라 실패하면 병합할 수 없다. backend 레포(`develop`)를 나란히 checkout해 Flyway SQL을 읽고, 임베딩 모델은 `actions/cache`로 캐시한다. 실제 LLM(`llm` 마커)은 돌리지 않는다. 필수 체크라 job에 `paths` 필터를 걸지 않는다.
  - `develop` push에서는 `test` 통과 뒤 `image` job이 GHCR에 `ghcr.io/dkfxnqlxmrkt/ai-interview-worker:develop`·`:develop-<git sha>`를 올린다(같은 이미지, 캐시는 `:buildcache`). PR에서는 돌지 않는다.
- 테스트 출력은 짧게 본다: 기본 `pytest -q --tb=short`, 실패 재확인은 `pytest -q --lf -x`, 범위를 아는 경우 파일·`-k`로 좁힌다. 통과한 테스트 로그나 긴 출력은 `| tail -30` 등으로 자른다.

## 커밋 규칙

- 스테이징 제외: `.env*`(`.env.example` 제외), `.venv/`, `__pycache__/`, `.pytest_cache/`, `.ruff_cache/`
- 같은 커밋에 둘 것
  - 새 의존성(`pyproject.toml`, `constraints.txt`)과 그것을 처음 쓰는 코드
  - 프롬프트 템플릿과 그 출력 파싱 코드(`app/llm/`)
- scope: `app/` 하위 패키지명(`api`, `rag`, `llm`, `consumer`, `scoring`, `db`)이나 영역(`config`, `logging`, `deps`, `claude`)

## PR 확인 사항

- 리뷰어 주의 항목(`.claude/aic.json`의 `reviewFlags`)에 걸리면 본문 "주요 변경 사항"에 아래를 적는다.
  - 내부 API `/ai/v1/*`(`app/api/`): 요청·응답 필드 변경 여부, backend 대응 필요 여부. 호환되지 않으면 `BREAKING CHANGE`
  - Kafka(`app/consumers/`): 토픽·헤더·본문·재시도/DLQ 변경 여부
  - DB 쓰기(`app/db/`): contracts.md 3장 Worker 쓰기 책임 범위 안인지
  - Worker DB 스키마(`migrations/`): 배포 순서(마이그레이션 → 새 이미지), 이전 이미지와 함께 돌아도 되는지, data-pipeline 대응 필요 여부
  - LLM·임베딩(`app/llm/`, `app/rag/`): 프롬프트·모델·타임아웃 변경과 그 근거(측정값)
  - 설정·의존성: 새 환경변수(`.claude/references/env.md` 갱신 여부), 추가·변경한 패키지
- 계약(API·Kafka·DB 쓰기)에 닿는 변경은 PR 전에 `contract-reviewer` 서브에이전트로 검토하고, 지적을 반영한다. 구현은 이 세션이 직접 한다.
- 본문 "테스트 및 검증 결과" 형식: "`ruff` 통과, `pytest` 통과 (n passed, n skipped)". 단위만 돌렸거나 실패가 있으면 그대로 적는다. contract-reviewer를 돌렸으면 결과를 한 줄로 적는다.

## 환경변수

로컬에서는 infra `.env` 하나를 채우면 된다(레포 `.env`는 덮어쓸 때만). 키·기본값·설명·우선순위는 [.claude/references/env.md](.claude/references/env.md)에 있다. 설정을 추가·변경할 때만 읽는다. 새 설정은 `app/core/config.py`의 `Settings`와 그 표에 함께 추가한다.

## 프로젝트 구조

```
app/
  main.py            # FastAPI 앱, lifespan에서 Consumer 시작·종료
  api/               # /ai/v1/questions 라우터, /health 라우터(health.py), 요청·응답 스키마(계약 그대로), 에러 응답
  questions/         # 질문 선택 규칙(policy, 순수 로직)과 QuestionService
  rag/               # 임베딩, pgvector 검색 (base.py: 인터페이스)
  llm/               # LLM Adapter 인터페이스(base.py)·구현, 프롬프트 템플릿, 응답 JSON 파싱
  consumers/         # 옛 흐름·새 흐름 Consumer 4개, 재시도·DLQ, 멱등성, 결과 발행
  scoring/           # 문항 채점·종합 리포트 생성 (Consumer와 분리해 단위 테스트). 새 흐름은 request_service.py
  db/                # 커넥션 풀(pool.py), 리포지토리(Worker 쓰기 책임 범위만)
  core/              # 설정(pydantic-settings), JSON 로깅, traceId contextvars
tests/unit/  tests/integration/
migrations/          # Worker 전용 DB의 Alembic 마이그레이션(env.py, versions/). 설정은 루트 alembic.ini
docs/                # 운영 문서 (E2E용 LLM 모드별 기동: e2e-llm-modes.md, 컨테이너 이미지: docker.md)
Dockerfile           # 멀티 스테이지(CPU torch, 임베딩 모델 포함, 비루트). .dockerignore는 허용 목록
```

## 개발 규칙

### 계약
- 내부 API 요청·응답 필드 이름·타입을 바꾸지 않는다. Core API는 계약과 다른 응답을 `503`으로 처리한다. 계약 변경이 필요하면 코드보다 Confluence 3-2 문서와 backend를 먼저 맞춘다.
- `/questions/next`: `qaHistory` 마지막이 `FOLLOW_UP`이면 반드시 `MAIN`. 꼬리질문의 `knowledgeId`·`idealAnswerSummary`는 직전 본질문의 값.
- 동기 API는 15초 안에 응답한다(Core API 응답 타임아웃). LLM 호출에는 그보다 짧은 타임아웃을 건다.
- LLM 출력은 Pydantic 모델로 검증한다. 파싱 실패는 명시적인 예외로 바꾸고, 점수는 0~100 범위로 검증한다.

### DB
- DB마다 스키마 주인이 다르다(AIS-105).
  - 면접 DB: backend Flyway가 원본이다. 이 레포에서 DDL·마이그레이션을 만들지 않는다.
  - Worker 전용 DB(`interview_knowledge`): 이 레포의 `migrations/versions/*.py`(Alembic)가 원본이다. 이미 배포된 버전은 고치지 않고 새 버전을 추가한다. 확장(`vector`)·DB·계정은 관리자 작업이 만든다. 데이터는 data-pipeline이 넣는다.
  - `protect-schema` 훅은 `migrations/*.py`·`alembic.ini`만 허용하고 그 밖의 SQL·마이그레이션 파일과 backend Flyway 수정을 차단한다.
- `migrations/env.py`에는 앱의 설정·로깅만 가져온다(임베딩 모델·torch를 불러오지 않는다).
- 두 DB는 조인할 수 없다. 면접 DB 조회에 `interview_knowledge`를 넣지 않고 `KnowledgeRepository.find_by_idx`로 읽는다. Worker DB 접속 실패를 "지식 없음"으로 삼키지 않는다(재시도 대상).
- `WORKER_DB_NAME`이 없으면 지식·조율도 면접 DB를 쓰고 풀을 하나만 연다(되돌리는 방법). 접속 규칙은 `Settings.for_worker_db`에만 둔다.
- Worker는 contracts.md 3장 "Worker가 쓰는 것"의 컬럼만 쓴다. Core API 소유 컬럼(`answer_text`, `finished_at`, `SKIPPED` 처리 등)은 읽기만 한다.
- 상태 변경은 조건부 갱신(`UPDATE ... WHERE status = :expected`)으로 하고 갱신 행 수를 확인한다.
- `knowledge_idx`는 FK가 없다. 참조하는 지식 행이 없어도 실패하지 않는다.

### Kafka
- 토픽을 만들지 않는다(Core API가 선언). Consumer Group은 옛 처리 `ai-answer-analyzer`·`ai-report-generator`, 새 처리 `ai-scoring-worker`·`ai-report-worker`. 토픽이 없는 Consumer만 재연결을 반복하고 나머지는 정상으로 돈다.
- 옛 처리 순서: `processed_events` INSERT(같은 트랜잭션, 0행이면 건너뜀) → 비즈니스 로직 → 커밋 → `report.generated` 발행 → 오프셋 커밋.
- 새 처리(`scoring.requested`·`report.requested`)는 면접 DB와 `processed_events`를 읽지도 쓰지도 않는다. 계산 → 결과 발행 확인 → 오프셋 커밋 순서다.
  - 핸들러는 직접 발행하지 않고 결과 레코드를 돌려준다. `MessageProcessor`가 발행이 확인될 때까지 레코드를 들고 재시도한다(포기 없음, 처리 예산 밖). 발행 실패로 LLM을 다시 부르거나 `FAILED`를 보내지 않는다.
  - 재시도 소진·예산 초과는 DLQ 적재 뒤 `FAILED` 결과를 보낸다. 형식 오류는 DLQ에만 넣는다.
  - 계산은 옛 처리와 같은 함수(`app/scoring/policy.py`, `to_analysis_values`)를 쓴다. 한쪽만 고치지 않는다.
- 오프셋은 처리(또는 DLQ 적재)가 끝난 뒤 수동 커밋한다. 자동 커밋을 쓰지 않는다.
- 재시도는 `1s → 2s → 4s` 최대 3회, 그 뒤 `<토픽>.dlq`(같은 파티션, `X-Retry-Count: 3`). 역직렬화·계약 위반은 재시도 없이 DLQ.
- 멱등성 판단은 본문 `eventId`로 한다. 헤더는 추적용이다.
- `report.generated` 발행 시 키는 `userId`, 헤더 `X-Trace-Id`·`X-Event-Id`·`X-Retry-Count: 0`, `occurredAt`은 `+09:00` ISO-8601.

### LLM 호출
- LLM 어댑터는 `create_llm_adapter`로 만든 뒤 반드시 `wrap_with_priority`로 감싸 **한 인스턴스**를 질문 서비스와 Kafka 런타임이 함께 쓴다(`app/main.py`). 감싸지 않으면 꼬리질문 우선 게이트가 적용되지 않아 채점 중 꼬리질문이 타임아웃(11초)을 넘겨 MAIN 대체된다.
- 꼬리질문은 동기(11s, 요청 데드라인 13s 안), 채점·리포트는 비동기(60s·120s, 전체 Pod 합계 동시 1건 목표)다.
- 게이트 상태는 `GateCoordinator`(`app/llm/coordination.py`)로 Pod 간에 공유한다. 실제 LLM은 Worker DB(`app/llm/pg_coordination.py`: advisory lock, LISTEN/NOTIFY, Pod당 전용 연결 2개. 세션 상태만 면접 DB에서 읽는다), fake·단위 테스트는 프로세스 내 구현을 쓴다. 동시 1건은 보장이 아니다: 처리 예산에서 계산한 대기 상한을 넘거나 조율용 DB 연결이 끊기면 겹쳐 실행한다. 꼬리질문은 조율용 DB를 기다리지 않는다.
- 꼬리질문을 시도할 때 대체용 본질문 후보 조회(임베딩 + pgvector)를 LLM 호출과 동시에 시작한다(`QuestionService`, 추측 실행). 대체가 타임아웃 시점에 끝나 있어 데드라인(13s)을 넘기지 않는다. 무작위 선택은 대체 확정 뒤에 하므로 선택 결과는 기존 대체와 같고, 꼬리질문이 성공하면 조회 Task를 취소한다.
- 꼬리질문이 시작되면 실행 중인 채점·리포트 LLM 호출을 취소(선점)하고, 꼬리질문 종료 + quiet 뒤 같은 요청을 처음부터 다시 실행한다. 선점은 예외가 아니며(호출자는 결과를 늦게 받을 뿐) per-call 타임아웃은 시도마다 새로 잰다. 선점 여부는 메시지 처리 데드라인(Processor가 바인딩)까지 남은 예산에서 남은 작업 예약 시간(ReportService가 바인딩한 뒤 호출 타임아웃 합 + 뒤 호출 수 × 호출당 대기 상한 63s, `app/core/deadline.py`)을 뺀 값이 재실행 비용 상한 이상인지로 판단한다(선점 때문에 처리 예산을 넘지 않음). `LLM_BACKGROUND_MAX_PREEMPTIONS`(3)는 보조 상한. 바깥 취소(종료·처리 예산)는 그대로 전파한다.

### 로그·보안
- 모든 로그는 JSON 한 줄, `service: "ai-worker"`, `traceId` 포함. `dlqTopic` 필드는 DLQ 적재 로그에만 넣는다.
- 답변 원문·LLM 프롬프트 전문·개인정보를 INFO 로그에 남기지 않는다. 필요하면 길이·ID만 남긴다.
- API Key·비밀번호는 환경변수로 주입한다. Claude는 `.env`를 읽지 않고, `.env`는 커밋하지 않는다.

## Git 워크플로

Git 규칙(브랜치·커밋·PR)은 [CONTRIBUTING.md](CONTRIBUTING.md)에 있다. 브랜치 생성·커밋·PR·병합 작업을 할 때만 읽는다. 규칙 원본은 Confluence다.

- 작업 사이클(공통 플러그인 `aic`): `/aic:start AIS-n` → 구현 → `/aic:commit` → `/aic:pr` → `/aic:finish`
- Python 파일을 수정하면 PostToolUse 훅이 해당 파일에 `ruff format`·`ruff check --fix`를 적용한다. 훅이 남은 린트 오류를 보고하면 그 위치를 고친다.
- 훅이 파일을 다시 쓰므로, 같은 파일을 이어서 수정할 때는 최신 내용을 다시 읽고 수정한다.

## 이슈 관리

- 이 레포의 에픽은 AIS-13(개인 레이블 `ai-worker`), 하위 작업 AIS-21(FastAPI·RAG·LLM Adapter) → AIS-22(Kafka Consumer·DLQ·레이스 가드). 계약·통합 테스트는 AIS-31.

## graphify

`graphify-out/`에 코드 지식 그래프(AST)가 있다. 함수·메서드의 **호출부를 찾을 때** 쓴다. 그 밖의 탐색은 grep·파일 읽기를 그대로 쓴다.

- `graphify callers NAME`: 호출부를 `file:line`으로 보여 준다. 그래프에 없는 호출도 `rg`로 교차 확인해 `graph-miss`로 함께 보여 준다. `ambiguous`가 나오면 `Class.method`나 `FILE:NAME`으로 다시 조회한다.
- 아래 경우에는 결과가 빠질 수 있으니 grep으로 다시 확인한다.
  - 출력에 `rg cross-check skipped`가 있다(`ripgrep`이 설치되지 않음).
  - React 컴포넌트다. JSX 사용처(`<Name`)는 `rg agrees`가 나와도 빠진다.
- 조회하기 전에 그래프가 없거나(새 worktree 등) 코드가 바뀌었으면 `graphify update .`를 실행한다(AST만, API 비용 없음). 코드를 고칠 때마다 돌리지 않는다.
- `graphify-out/`은 커밋하지 않는다(`.gitignore`).

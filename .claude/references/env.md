# 환경변수

앱 설정 키 목록. 원본은 `app/core/config.py`의 `Settings`다. 새 설정은 `Settings`와 이 표에 함께 추가한다.

## 로컬 설정 파일

- infra `.env` 하나를 채우면 된다: `../ai-interview-infra/.env` (git 미추적, 키 목록은 infra `.env.example`). backend와 같은 파일을 쓴다. worker가 쓰는 키는 `DB_PASSWORD`(또는 `WORKER_DB_PASSWORD`), 선택으로 나머지 `WORKER_DB_*`·`LLM_PROVIDER`·`OLLAMA_BASE_URL`·`LLM_MODEL`이다. 계정 서비스(`ai-interview-account`) 등 다른 서비스가 쓰는 키(`JWT_PRIVATE_KEY`, `GOOGLE_*`, `MAIL_*` 등)는 무시한다(`extra="ignore"`).
- 레포 `.env`는 infra 값을 이 레포에서만 덮어쓸 때만 만든다. 이 레포에 `.env.example`은 두지 않는다.
- 우선순위: 실제 환경변수 > 레포 `.env` > infra `.env` > 기본값. 키는 대소문자를 가리지 않는다.
- 경로는 실행 디렉터리 기준이다(`ENV_FILES`). 레포 루트에서 `uvicorn`을 실행한다. 파일이 없으면 건너뛰고 환경변수만 쓴다.
- 컨테이너 이미지에는 env 파일이 없다. 환경변수로만 넣는다(`docs/docker.md`). 이미지가 `HF_HOME=/opt/hf`, `HF_HUB_OFFLINE=1`, `TRANSFORMERS_OFFLINE=1`을 설정한다(앱 설정 키가 아니다).
- 테스트는 env 파일을 읽지 않는다(`tests/conftest.py`가 `env_file`을 끈다). 우선순위는 `tests/unit/test_core_config.py`가 가짜 파일로 검증한다.

## 키

빈 문자열로 준 `DB_HOST`·`DB_PORT`·`DB_PASSWORD`·`WORKER_DB_*`는 없는 것으로 본다. Consumer Group 이름은 설정이 아니라 `app/consumers/runtime.py`의 상수다.

| 키 | 기본값 | 설명 |
| --- | --- | --- |
| `WORKER_DB_NAME` `WORKER_DB_USER` | `ai_interview_worker` `ai_interview_worker` | Worker 전용 DB. `DB_NAME`·`DB_USER`는 다른 서비스 값이라 읽지 않는다. 면접 DB 이름(`ai_interview`)을 넣으면 앱과 `alembic` 모두 설정 단계에서 거부한다 |
| `WORKER_DB_PASSWORD` | `DB_PASSWORD`의 값 | 둘 중 하나는 필수. 없으면 설정 단계에서 실패 |
| `WORKER_DB_HOST` `WORKER_DB_PORT` | `DB_HOST` `DB_PORT`의 값, 그것도 없으면 `localhost` `5432` | |
| `EMBEDDING_MODEL_NAME` | `jhgan/ko-sroberta-multitask` | 지식 베이스 적재 모델과 같아야 한다 |
| `LLM_PROVIDER` | `ollama` | `ollama` \| `fake` |
| `OLLAMA_BASE_URL` | `http://localhost:11434` | |
| `LLM_MODEL` | `qwen2.5:3b` | |
| `LLM_TIMEOUT_SECONDS` | `11` | 꼬리질문(동기 API) LLM 타임아웃. `REQUEST_DEADLINE_SECONDS`보다 1.5초 이상 작아야 한다(기동 시 검증, 타임아웃 뒤 MAIN 대체까지 데드라인 안). (0 < x < 15) |
| `LLM_EVALUATION_TIMEOUT_SECONDS` | `60` | 답변 채점(비동기) LLM 타임아웃 |
| `LLM_KEEP_ALIVE` | `30m` | Ollama 모델 메모리 유지 시간 (유휴 후 재로딩 방지) |
| `RAG_CANDIDATE_LIMIT` | `10` | 본질문 유사도 후보 수 |
| `DB_POOL_MIN_SIZE` `DB_POOL_MAX_SIZE` | `1` `5` | 일반 풀 크기. 이와 별개로 `LLM_PROVIDER=ollama`면 LLM 게이트 조율용 연결을 Pod당 2개 더 쓴다(`application_name=ai-worker-llm-gate`). 기본값에서 Pod당 최대 7개다(3 Pod면 21개) |
| `DB_POOL_TIMEOUT_SECONDS` | `3` | 풀에서 커넥션을 기다리는 최대 시간 |
| `DB_STATEMENT_TIMEOUT_MS` | `2000` | 쿼리 1건 최대 실행 시간 (`statement_timeout`) |
| `REQUEST_DEADLINE_SECONDS` | `13` | 질문 API 요청 전체 데드라인 (15초 미만) |
| `LLM_REPORT_TIMEOUT_SECONDS` | `120` | 종합 리포트(비동기) LLM 타임아웃 |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | |
| `KAFKA_CONSUMERS_ENABLED` | `true` | `false`면 Consumer·Producer를 띄우지 않음 (질문 API만 실행) |
| `KAFKA_RETRY_INITIAL_SECONDS` `KAFKA_RETRY_MULTIPLIER` `KAFKA_RETRY_MAX_ATTEMPTS` | `1` `2` `3` | 1s→2s→4s 재시도 후 `<토픽>.dlq` |
| `KAFKA_MAX_POLL_INTERVAL_MS` | `900000` | 리포트 생성이 몇 분 걸릴 수 있어 기본(5분)보다 길게 |
| `KAFKA_MESSAGE_BUDGET_SECONDS` | `480` | 메시지당 처리 예산. 넘으면 재시도 없이 DLQ (분석 타임아웃 10분 안) |
| `LLM_BACKGROUND_CONCURRENCY` | `1` | 채점·리포트 LLM 동시 호출 수 (**전체 Pod 합계**, PostgreSQL advisory lock). 보장이 아니라 목표다: 메시지 처리 예산에서 계산한 대기 상한(기본값에서 채점 357초, 리포트 297초)을 넘으면 `LLM 백그라운드 자리 대기 상한 도달, 자리 없이 진행` WARNING을 남기고 겹쳐 실행한다. 조율용 DB 연결이 끊긴 동안과 `LLM_PROVIDER=fake`는 프로세스당. 모든 Pod가 같은 값을 써야 한다 |
| `LLM_BACKGROUND_DELAY_SECONDS` `LLM_BACKGROUND_QUIET_SECONDS` | `3` `5` | 꼬리질문 우선: 리포트의 시작 지연(다른 세션 꼬리질문 보호용. 채점에는 없다), 마지막 꼬리질문 뒤 대기(모든 백그라운드 호출) |
| `LLM_BACKGROUND_MAX_PREEMPTIONS` | `3` | 꼬리질문 선점: 꼬리질문이 시작되면 실행 중인 채점·리포트 LLM 호출을 취소하고 꼬리질문 뒤 처음부터 다시 실행한다. 선점은 메시지 처리 데드라인까지 남은 예산이 재실행 비용 상한(`LLM_TIMEOUT_SECONDS` + quiet + 대기 상한 60s + 작업 타임아웃) 이상일 때만 한다. 이 값은 호출 1건당 선점 횟수 보조 상한(넘으면 끝까지 실행). `0`이면 선점 안 함. `LLM_PROVIDER=fake`면 0 |
| `LOG_LEVEL` | `INFO` | |

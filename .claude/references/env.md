# 환경변수

앱 설정 키 목록. 원본은 `app/core/config.py`의 `Settings`다. 새 설정은 `Settings`와 이 표에 함께 추가한다.

## 로컬 설정 파일

- infra `.env` 하나를 채우면 된다: `../ai-interview-infra/.env` (git 미추적, 키 목록은 infra `.env.example`). backend와 같은 파일을 쓴다. worker가 쓰는 키는 `DB_NAME`·`DB_USER`·`DB_PASSWORD`, 선택으로 `WORKER_DB_*`·`LLM_PROVIDER`·`OLLAMA_BASE_URL`·`LLM_MODEL`이다. 계정 서비스(`ai-interview-account`) 등 다른 서비스가 쓰는 키(`JWT_PRIVATE_KEY`, `GOOGLE_*`, `MAIL_*` 등)는 무시한다(`extra="ignore"`).
- 레포 `.env`는 infra 값을 이 레포에서만 덮어쓸 때만 만든다. 이 레포에 `.env.example`은 두지 않는다.
- 우선순위: 실제 환경변수 > 레포 `.env` > infra `.env` > 기본값. 키는 대소문자를 가리지 않는다.
- 경로는 실행 디렉터리 기준이다(`ENV_FILES`). 레포 루트에서 `uvicorn`을 실행한다. 파일이 없으면 건너뛰고 환경변수만 쓴다.
- 컨테이너 이미지에는 env 파일이 없다. 환경변수로만 넣는다(`docs/docker.md`). 이미지가 `HF_HOME=/opt/hf`, `HF_HUB_OFFLINE=1`, `TRANSFORMERS_OFFLINE=1`을 설정한다(앱 설정 키가 아니다).
- 테스트는 env 파일을 읽지 않는다(`tests/conftest.py`가 `env_file`을 끈다). 우선순위는 `tests/unit/test_core_config.py`가 가짜 파일로 검증한다.

## 키

| 키 | 기본값 | 설명 |
| --- | --- | --- |
| `DB_HOST` `DB_PORT` `DB_NAME` `DB_USER` | `localhost` `5432` `ai_interview` `ai_interview` | data-pipeline과 같은 키 |
| `DB_PASSWORD` | (필수) | 없으면 기동 시 설정 단계에서 실패 |
| `WORKER_DB_NAME` | (없음) | Worker 전용 DB 이름(배포 값 `ai_interview_worker`). 있으면 지식 조회와 LLM 게이트 조율이 이 DB를 쓴다. 없으면 나머지 `WORKER_DB_*`를 무시하고 `DB_*` 하나만 쓴다. `alembic`은 이 값이 없으면 실행을 거부한다. 빈 문자열은 없는 것으로 본다(`WORKER_DB_*` 모두) |
| `WORKER_DB_USER` | `ai_interview_worker` | `DB_USER`를 따라가지 않는다 |
| `WORKER_DB_PASSWORD` `WORKER_DB_HOST` `WORKER_DB_PORT` | `DB_PASSWORD` `DB_HOST` `DB_PORT`의 값 | |
| `EMBEDDING_MODEL_NAME` | `jhgan/ko-sroberta-multitask` | 지식 베이스 적재 모델과 같아야 한다 |
| `LLM_PROVIDER` | `ollama` | `ollama` \| `fake` |
| `OLLAMA_BASE_URL` | `http://localhost:11434` | |
| `LLM_MODEL` | `qwen2.5:3b` | |
| `LLM_TIMEOUT_SECONDS` | `11` | 꼬리질문(동기 API) LLM 타임아웃. `REQUEST_DEADLINE_SECONDS`보다 1.5초 이상 작아야 한다(기동 시 검증, 타임아웃 뒤 MAIN 대체까지 데드라인 안). (0 < x < 15) |
| `LLM_EVALUATION_TIMEOUT_SECONDS` | `60` | 답변 채점(비동기) LLM 타임아웃 |
| `LLM_KEEP_ALIVE` | `30m` | Ollama 모델 메모리 유지 시간 (유휴 후 재로딩 방지) |
| `RAG_CANDIDATE_LIMIT` | `10` | 본질문 유사도 후보 수 |
| `DB_POOL_MIN_SIZE` `DB_POOL_MAX_SIZE` | `1` `5` | 일반 풀 크기. `WORKER_DB_NAME`이 있으면 면접 DB와 Worker DB에 같은 크기의 풀을 하나씩 연다. 이와 별개로 `LLM_PROVIDER=ollama`면 LLM 게이트 조율용 연결을 Pod당 2개 더 쓴다(`application_name=ai-worker-llm-gate`, Worker DB). 기본값에서 Pod당 최대 연결은 면접 DB 5개 + Worker DB 7개 = 12개다(3 Pod면 36개). `WORKER_DB_NAME`이 없으면 면접 DB 7개다 |
| `DB_POOL_TIMEOUT_SECONDS` | `3` | 풀에서 커넥션을 기다리는 최대 시간 |
| `DB_STATEMENT_TIMEOUT_MS` | `2000` | 쿼리 1건 최대 실행 시간 (`statement_timeout`) |
| `REQUEST_DEADLINE_SECONDS` | `13` | 질문 API 요청 전체 데드라인 (15초 미만) |
| `LLM_REPORT_TIMEOUT_SECONDS` | `120` | 종합 리포트(비동기) LLM 타임아웃 |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | |
| `KAFKA_CONSUMERS_ENABLED` | `true` | `false`면 Consumer·Producer를 띄우지 않음 (질문 API만 실행) |
| `KAFKA_ANSWER_CONSUMER_GROUP` `KAFKA_REPORT_CONSUMER_GROUP` | `ai-answer-analyzer` `ai-report-generator` | 계약 값. 바꾸지 않는다. 새 흐름의 그룹(`ai-scoring-worker`·`ai-report-worker`)은 설정이 아니라 `app/consumers/runtime.py`의 상수다 |
| `KAFKA_RETRY_INITIAL_SECONDS` `KAFKA_RETRY_MULTIPLIER` `KAFKA_RETRY_MAX_ATTEMPTS` | `1` `2` `3` | 1s→2s→4s 재시도 후 `<토픽>.dlq` |
| `KAFKA_MAX_POLL_INTERVAL_MS` | `900000` | 리포트 생성이 몇 분 걸릴 수 있어 기본(5분)보다 길게 |
| `REPORT_PENDING_WAIT_SECONDS` `REPORT_PENDING_POLL_SECONDS` | `60` `2` | 레이스 가드 대기 최대 시간·확인 간격 |
| `KAFKA_MESSAGE_BUDGET_SECONDS` | `480` | 메시지당 처리 예산. 넘으면 재시도 없이 DLQ (분석 타임아웃 10분 안) |
| `LLM_BACKGROUND_CONCURRENCY` | `1` | 채점·리포트 LLM 동시 호출 수 (**전체 Pod 합계**, PostgreSQL advisory lock). 보장이 아니라 목표다: 메시지 처리 예산에서 계산한 대기 상한(기본값에서 채점 357초, 리포트 297초)을 넘으면 `LLM 백그라운드 자리 대기 상한 도달, 자리 없이 진행` WARNING을 남기고 겹쳐 실행한다. 조율용 DB 연결이 끊긴 동안과 `LLM_PROVIDER=fake`는 프로세스당. 모든 Pod가 같은 값을 써야 한다 |
| `LLM_BACKGROUND_DELAY_SECONDS` `LLM_BACKGROUND_QUIET_SECONDS` | `3` `5` | 꼬리질문 우선: 리포트·리포트 워커 직접 채점의 시작 지연(다른 세션 꼬리질문 보호용 최소 지연), 마지막 꼬리질문 뒤 대기(모든 백그라운드 호출) |
| `LLM_BACKGROUND_SESSION_WAIT_SECONDS` | `30` | 꼬리질문 우선: answer.submitted 채점이 그 세션의 다음 질문 응답(`/questions/next`) 또는 면접 종료를 기다리는 상한. 이 경로는 delay 미적용. `LLM_PROVIDER=fake`면 0 |
| `LLM_BACKGROUND_MAX_PREEMPTIONS` | `3` | 꼬리질문 선점: 꼬리질문이 시작되면 실행 중인 채점·리포트 LLM 호출을 취소하고 꼬리질문 뒤 처음부터 다시 실행한다. 선점은 메시지 처리 데드라인까지 남은 예산에서 남은 작업 예약 시간(직접 채점 남은 문항 × `LLM_EVALUATION_TIMEOUT_SECONDS` + `LLM_REPORT_TIMEOUT_SECONDS` + 뒤 호출 수 × 호출당 대기 상한 `LLM_BACKGROUND_DELAY_SECONDS` + 60s)을 뺀 값이 재실행 비용 상한(`LLM_TIMEOUT_SECONDS` + quiet + 대기 상한 60s + 작업 타임아웃) 이상일 때만 한다. 이 값은 호출 1건당 선점 횟수 보조 상한(넘으면 끝까지 실행). `0`이면 선점 안 함. `LLM_PROVIDER=fake`면 0 |
| `LOG_LEVEL` | `INFO` | |

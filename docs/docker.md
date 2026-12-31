# 컨테이너 이미지 빌드·실행

`Dockerfile`(레포 루트)로 AI Worker 이미지를 만든다(AIS-43). k3s 배포(AIS-27)와 CI 이미지 빌드(`develop` 이미지 AIS-73, 운영 이미지 AIS-29)가 이 Dockerfile을 쓴다.

## 구성

| 단계 | 내용 |
| --- | --- |
| `builder` | `python:3.13-slim`, `/opt/venv`에 CPU 전용 torch(`download.pytorch.org/whl/cpu`) → `pyproject.toml` 런타임 의존성 설치. 버전은 `constraints.txt`로 고정하고, 거기 없는 패키지가 설치되면 빌드가 실패한다 |
| `model` | 임베딩 모델 `jhgan/ko-sroberta-multitask`를 `HF_HOME=/opt/hf`에 받고, 오프라인 로드(768차원)를 확인 |
| `runtime` | venv·모델 캐시·`app/`·마이그레이션(`alembic.ini`, `migrations/`)만 복사. 비루트 `app`(uid 10001)으로 `uvicorn app.main:app --host 0.0.0.0 --port 8000` |

- 런타임은 `HF_HUB_OFFLINE=1`·`TRANSFORMERS_OFFLINE=1`이다. 기동할 때 HuggingFace Hub에 요청하지 않는다. (로그의 `Could not reach the Hub ... offline mode is enabled` WARNING은 오프라인 모드 안내이며 요청은 나가지 않는다)
- `.dockerignore`는 허용 목록(`pyproject.toml`, `constraints.txt`, `app/`, `alembic.ini`, `migrations/`)이다. `.env*`·`.venv`·`tests/`·`.git` 등은 빌드 컨텍스트에 들어가지 않는다.
- Ollama는 이미지에 없다. `OLLAMA_BASE_URL`로 외부 Ollama에 연결한다.
- `HEALTHCHECK`는 `GET /health`를 부른다(k8s는 이를 쓰지 않으므로 매니페스트에 probe를 따로 둔다).
- 모델을 바꾸려면 `--build-arg EMBEDDING_MODEL_NAME=...`과 실행 시 `EMBEDDING_MODEL_NAME`을 같이 바꾼다(지식 베이스 적재 모델과 같아야 한다).

## 빌드

```bash
docker build -t ai-interview-worker:local .
```

## CI 이미지와 로컬 k3d 자동 배포

`develop`에 병합하면 로컬 k3d까지 사람 손 없이 배포된다(AIS-73). 운영 이미지·배포는 AIS-29 범위다.

1. `develop` push → CI(`.github/workflows/ci.yml`)의 `test` 통과 → `image` job이 이미지를 빌드해 GHCR에 올린다. PR에서는 올리지 않는다.
2. 로컬 k3d의 ArgoCD Image Updater가 `develop` 태그의 digest 변경을 보고 새 이미지를 배포한다.

| 태그 (`ghcr.io/dkfxnqlxmrkt/ai-interview-worker`) | 용도 |
| --- | --- |
| `develop` | 최신 `develop` 이미지. Image Updater가 추적한다 |
| `develop-<git sha>` | 같은 이미지의 커밋 추적용 태그(전체 sha) |
| `buildcache` | CI 빌드 캐시. 실행용 이미지가 아니다 |

- 패키지가 공개라 로그인 없이 받는다: `docker pull ghcr.io/dkfxnqlxmrkt/ai-interview-worker:develop`
- 이미지가 어느 커밋인지는 `org.opencontainers.image.revision` 라벨로 확인한다. 이 라벨 때문에 앱 코드가 같아도 커밋마다 digest가 달라진다.
- 클러스터 설치, 배포 확인, 되돌리기는 gitops 레포 `docs/deploy.md`를 따른다.

## 실행

컨테이너 안에는 infra `.env`가 없다. 설정은 환경변수로 넣는다(키는 [.claude/references/env.md](../.claude/references/env.md)).

| 키 | 컨테이너에서 |
| --- | --- |
| `DB_PASSWORD` | 필수 |
| `DB_HOST` `DB_PORT` `DB_NAME` `DB_USER` | 기본값이 `localhost`라 컨테이너에서는 DB 주소를 넣어야 한다(infra compose 네트워크에서는 `postgres`) |
| `WORKER_DB_NAME` `WORKER_DB_USER` `WORKER_DB_PASSWORD` | Worker 전용 DB. `WORKER_DB_NAME`이 없으면 `DB_*`만 쓴다. 주소는 `DB_HOST`·`DB_PORT`를 함께 쓰므로 다를 때만 `WORKER_DB_HOST`·`WORKER_DB_PORT`를 넣는다 |
| `KAFKA_BOOTSTRAP_SERVERS` | 브로커 주소(infra compose 네트워크에서는 `kafka:29092`). Kafka 없이 질문 API만 띄우려면 `KAFKA_CONSUMERS_ENABLED=false` |
| `LLM_PROVIDER` `OLLAMA_BASE_URL` `LLM_MODEL` | Ollama 주소. Ollama 없이 띄우려면 `LLM_PROVIDER=fake` |

### Worker 전용 DB 마이그레이션

같은 이미지로 앱보다 먼저 실행한다. DB·계정·`vector` 확장은 관리자 작업이 미리 만든다(일반 계정은 확장을 만들 수 없다. 확장이 없으면 실패하고 아무것도 남기지 않는다).

```bash
alembic upgrade head             # 적용. 이미 최신이면 할 일 없이 0으로 끝난다
alembic current --check-heads    # 이 이미지의 최신 버전까지 적용됐으면 0, 아니면 0이 아닌 값
```

- 필요한 환경변수는 앱과 같다. `WORKER_DB_NAME`이 없으면 거부한다. 쓰지 않더라도 `DB_PASSWORD`는 있어야 한다(앱과 같은 설정을 읽는다).
- 여러 곳에서 동시에 실행해도 안전하다. advisory lock으로 한 곳만 적용하고 나머지는 기다렸다가 할 일 없이 끝난다. `current`도 진행 중인 적용이 끝날 때까지 기다린다.
- 비루트·읽기 전용 파일시스템에서 돈다. 메모리는 최대 약 73MiB(torch·임베딩 모델을 불러오지 않는다), DB 연결은 1개다.
- 전환 순서: 마이그레이션 → 지식 데이터 복사(번호·시퀀스 값 그대로) → 앱에 `WORKER_DB_NAME` 설정. 복사 전에 켜면 지식이 비어 질문 API가 503이 된다. 되돌릴 때는 `WORKER_DB_NAME`만 뺀다.
- 켜거나 빼는 롤링 배포 중에는 옛 Pod와 새 Pod가 서로 다른 DB에서 조율하므로 채점이 잠시 겹칠 수 있다. 배포가 끝나면 풀린다.
- 이미지를 예전 버전으로 되돌리면 그 이미지에 없는 버전이 DB에 있을 수 있다. 이때는 `current --check-heads`와 `upgrade head`가 실패한다. 첫 버전(`0001`)만 있는 지금은 생기지 않는다.

infra Kafka에는 리스너가 둘 있다: 호스트용 `localhost:9092`, compose 네트워크 컨테이너용 `kafka:29092`(AIS-55). 컨테이너로 띄운 worker는 `kafka:29092`를 쓴다.

### infra compose `app` 프로필 (기본)

infra 레포에서 띄운다. compose가 이 레포를 빌드한다. infra `.env`를 `env_file`로 넘기지 않고 필요한 값만 `environment`로 준다(`DB_HOST=postgres`, `KAFKA_BOOTSTRAP_SERVERS=kafka:29092` 등). DB는 관리자 권한이 없는 `ai_interview_app` 계정으로 붙고, 비밀번호는 `INTERVIEW_DB_PASSWORD`(없으면 `DB_PASSWORD`)다. LLM 등 선택 설정은 셸 변수나 `.env`에 값이 있을 때만 넘어간다. `.env`로 바꿀 새 설정은 compose에도 키를 추가해야 한다. 명령·서비스 구성의 원본은 infra `CLAUDE.md`와 `docker-compose.yml`이다.

```bash
cd ../ai-interview-infra
docker compose --profile app up -d --build                      # postgres·kafka + account·backend·worker·notification
LLM_PROVIDER=fake docker compose --profile app up -d --build    # Ollama 없이 (worker fake 모드)
docker compose --profile app ps                                 # healthy 확인 (worker healthcheck: GET /health)
```

- worker는 호스트 `8000` 포트를 쓴다. 호스트에서 `uvicorn`을 이미 띄웠으면 먼저 끈다.
- `LLM_PROVIDER`는 셸 변수 > infra `.env` > `ollama` 순서다.

### 단독 `docker run`

이 레포에서 만든 이미지를 infra compose 네트워크(`ai-interview-infra_default`, infra postgres·kafka가 떠 있어야 한다)에 붙인다. 비밀값은 infra `.env`를 `--env-file`로 넘긴다(Docker가 읽으며 이미지에는 들어가지 않는다). `-e`로 준 값이 `--env-file` 값보다 우선한다. `.env`의 `DB_USER`는 관리자 계정이라 compose처럼 `-e DB_USER=ai_interview_app`으로 덮어쓴다(이 계정은 infra의 `interview-db-init`이 만든다). `INTERVIEW_DB_PASSWORD`를 따로 두었으면 `-e DB_PASSWORD=...`로 그 값을 준다. `--env-file`은 다른 서비스의 비밀값(`JWT_PRIVATE_KEY` 등)까지 컨테이너에 넣으므로 로컬 확인에만 쓴다.

```bash
docker run --rm --network ai-interview-infra_default -p 8000:8000 \
  --env-file ../ai-interview-infra/.env \
  -e DB_HOST=postgres -e KAFKA_BOOTSTRAP_SERVERS=kafka:29092 \
  -e DB_USER=ai_interview_app \
  -e LLM_PROVIDER=fake \
  ai-interview-worker:local
```

- 네트워크 이름은 infra compose 프로젝트 이름(폴더 이름 `ai-interview-infra`) 기준이다. `docker network ls`로 확인한다.
- DB 접속은 기동 시 fail fast다(`pool.open` 10초). DB가 없으면 임베딩 로드 전에 기동이 실패한다.
- 호스트의 8000 포트가 이미 쓰이고 있으면 `-p 8001:8000`처럼 호스트 쪽 포트만 바꾼다.

### 컨테이너에서 호스트 Ollama 쓰기

컨테이너의 `localhost`는 호스트가 아니다. 호스트 Ollama는 `host.docker.internal`로 부른다(compose `app` 프로필은 이미 이렇게 설정돼 있다). 단독 `docker run`에서는 위 명령의 `-e LLM_PROVIDER=fake` 대신 아래를 넣는다.

```bash
  --add-host host.docker.internal:host-gateway \
  -e LLM_PROVIDER=ollama -e OLLAMA_BASE_URL=http://host.docker.internal:11434 \
```

- Ollama가 기본값(`127.0.0.1:11434`)에만 열려 있으면 컨테이너에서 닿지 않는다. 호스트 Ollama를 `OLLAMA_HOST=0.0.0.0:11434`로 띄워 열거나(외부 노출에 주의), 그렇게 하지 않으려면 `LLM_PROVIDER=fake`로 띄운다.
- 닿는지 확인: `curl -s localhost:8000/health/llm`(LLM 접속 가능 여부, [e2e-llm-modes.md](e2e-llm-modes.md)).

## 측정값 (2026-12-12, 12코어 CPU, Docker 29.10)

당시 조건으로 잰 값이다. 기동 시간은 AIS-55 이전 방식(`--network host`, 호스트 `localhost`의 DB·Kafka·Ollama)으로 쟀다.

| 항목 | 값 |
| --- | --- |
| 이미지 크기 | 압축(레지스트리 전송) 873MB, 풀린 크기 약 2.0GB (venv 1.5GB 중 torch 809MB, 모델 캐시 423MB) |
| 첫 빌드 시간 | 약 2분 30초(캐시 없음) |
| 기동 시간: `docker run` → `/health` 200, `LLM_PROVIDER=fake` | 4.6초 (lifespan 0.26초, 그중 임베딩 로드·워밍업 0.23초. 나머지는 torch·transformers import) |
| 기동 시간: `LLM_PROVIDER=ollama` + Kafka | 18.4초 (Ollama 워밍업 13.9초 포함. Ollama에 모델이 이미 올라가 있으면 줄어든다) |
| 기동 직후 메모리 | 약 385MiB (`docker stats`, Ollama 제외) |
| 오프라인 임베딩 로드 (`--network none`, import 포함) | 3.4초 |

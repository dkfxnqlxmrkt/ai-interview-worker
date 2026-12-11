# 컨테이너 이미지 빌드·실행

`Dockerfile`(레포 루트)로 AI Worker 이미지를 만든다(AIS-43). k3s 배포(AIS-27)·CI 이미지 빌드(AIS-29)가 이 이미지를 쓴다.

## 구성

| 단계 | 내용 |
| --- | --- |
| `builder` | `python:3.13-slim`, `/opt/venv`에 CPU 전용 torch(`download.pytorch.org/whl/cpu`) → `pyproject.toml` 런타임 의존성 설치 |
| `model` | 임베딩 모델 `jhgan/ko-sroberta-multitask`를 `HF_HOME=/opt/hf`에 받고, 오프라인 로드(768차원)를 확인 |
| `runtime` | venv·모델 캐시·`app/`만 복사. 비루트 `app`(uid 10001)으로 `uvicorn app.main:app --host 0.0.0.0 --port 8000` |

- 런타임은 `HF_HUB_OFFLINE=1`·`TRANSFORMERS_OFFLINE=1`이다. 기동할 때 HuggingFace Hub에 요청하지 않는다. (로그의 `Could not reach the Hub ... offline mode is enabled` WARNING은 오프라인 모드 안내이며 요청은 나가지 않는다)
- `.dockerignore`는 허용 목록(`pyproject.toml`, `app/`)이다. `.env*`·`.venv`·`tests/`·`.git` 등은 빌드 컨텍스트에 들어가지 않는다.
- Ollama는 이미지에 없다. `OLLAMA_BASE_URL`로 외부 Ollama에 연결한다.
- `HEALTHCHECK`는 `GET /health`를 부른다(k8s는 이를 쓰지 않으므로 매니페스트에 probe를 따로 둔다).
- 모델을 바꾸려면 `--build-arg EMBEDDING_MODEL_NAME=...`과 실행 시 `EMBEDDING_MODEL_NAME`을 같이 바꾼다(지식 베이스 적재 모델과 같아야 한다).

## 빌드

```bash
docker build -t ai-interview-worker:local .
```

## 실행

컨테이너 안에는 infra `.env`가 없다. 설정은 환경변수로 넣는다(키는 [.claude/references/env.md](../.claude/references/env.md)).

| 키 | 컨테이너에서 |
| --- | --- |
| `DB_PASSWORD` | 필수 |
| `DB_HOST` `DB_PORT` `DB_NAME` `DB_USER` | 기본값이 `localhost`라 bridge 네트워크에서는 DB 주소를 넣어야 한다 |
| `KAFKA_BOOTSTRAP_SERVERS` | 브로커 주소. Kafka 없이 질문 API만 띄우려면 `KAFKA_CONSUMERS_ENABLED=false` |
| `LLM_PROVIDER` `OLLAMA_BASE_URL` `LLM_MODEL` | Ollama 주소. Ollama 없이 띄우려면 `LLM_PROVIDER=fake` |

로컬 인프라(`ai-interview-infra` compose)에 붙일 때는 `--network host`를 쓴다. infra Kafka의 advertised listener가 `localhost:9092`라서 bridge 네트워크의 컨테이너는 브로커에 붙지 못한다. 비밀값은 infra `.env`를 `--env-file`로 넘긴다(Docker가 읽으며 이미지에는 들어가지 않는다).

```bash
docker run --rm --network host \
  --env-file ../ai-interview-infra/.env \
  -e OLLAMA_BASE_URL=http://localhost:11434 \
  ai-interview-worker:local
```

- DB 접속은 기동 시 fail fast다(`pool.open` 10초). DB가 없으면 임베딩 로드 전에 기동이 실패한다.
- 호스트의 8000 포트가 이미 쓰이고 있으면 명령 뒤에 `uvicorn app.main:app --host 0.0.0.0 --port 8001`처럼 포트를 바꿔 넣는다.

## 측정값 (2026-12-12, 12코어 CPU, Docker 29.10)

| 항목 | 값 |
| --- | --- |
| 이미지 크기 | 압축(레지스트리 전송) 873MB, 풀린 크기 약 2.0GB (venv 1.5GB 중 torch 809MB, 모델 캐시 423MB) |
| 첫 빌드 시간 | 약 2분 30초(캐시 없음) |
| 기동 시간: `docker run` → `/health` 200, `LLM_PROVIDER=fake` | 4.6초 (lifespan 0.26초, 그중 임베딩 로드·워밍업 0.23초. 나머지는 torch·transformers import) |
| 기동 시간: `LLM_PROVIDER=ollama` + Kafka | 18.4초 (Ollama 워밍업 13.9초 포함. Ollama에 모델이 이미 올라가 있으면 줄어든다) |
| 기동 직후 메모리 | 약 385MiB (`docker stats`, Ollama 제외) |
| 오프라인 임베딩 로드 (`--network none`, import 포함) | 3.4초 |

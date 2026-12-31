# syntax=docker/dockerfile:1
# AI Worker 컨테이너 이미지 (AIS-43). 빌드·실행 방법은 docs/docker.md
#
# builder: venv에 CPU torch와 의존성을 설치한다.
# model:   임베딩 모델을 HF 캐시에 받아 두고 오프라인 로드를 확인한다.
# runtime: venv·모델 캐시·app/·마이그레이션만 복사하고 비루트 사용자로 uvicorn을 실행한다.

ARG PYTHON_IMAGE=python:3.13-slim

FROM ${PYTHON_IMAGE} AS builder
ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1
RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"
# CPU 전용 torch를 먼저 설치한다. 뒤의 sentence-transformers가 CUDA 휠을 끌어오지 않는다
# 버전은 간접 의존성까지 constraints.txt로 고정한다(CI·로컬과 같은 파일)
COPY constraints.txt /tmp/constraints.txt
RUN pip install -c /tmp/constraints.txt torch --index-url https://download.pytorch.org/whl/cpu
# pyproject.toml의 런타임 의존성만 설치한다(app/ 변경이 이 레이어 캐시를 깨지 않게)
COPY pyproject.toml /tmp/pyproject.toml
RUN python -c "import tomllib; deps = tomllib.load(open('/tmp/pyproject.toml', 'rb'))['project']['dependencies']; open('/tmp/requirements.txt', 'w').write('\n'.join(deps))" \
    && pip install -c /tmp/constraints.txt -r /tmp/requirements.txt \
    && python -c "import torch; assert not torch.cuda.is_available() and '+cpu' in torch.__version__, torch.__version__"
# constraints.txt에 없는 패키지가 설치됐으면 출력하고 실패한다
RUN ! pip freeze | grep -vxFf /tmp/constraints.txt

FROM builder AS model
ARG EMBEDDING_MODEL_NAME=jhgan/ko-sroberta-multitask
ENV HF_HOME=/opt/hf
# SentenceTransformer로 받아야 런타임 로드에 필요한 파일만 캐시에 남는다
RUN python -c "from sentence_transformers import SentenceTransformer; SentenceTransformer('${EMBEDDING_MODEL_NAME}', device='cpu')" \
    && HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 python -c "from sentence_transformers import SentenceTransformer; m = SentenceTransformer('${EMBEDDING_MODEL_NAME}', device='cpu'); assert m.encode('확인').shape == (768,)" \
    && rm -rf /opt/hf/xet /opt/hf/hub/.locks

FROM ${PYTHON_IMAGE} AS runtime
ARG APP_UID=10001
RUN groupadd --system --gid ${APP_UID} app \
    && useradd --system --uid ${APP_UID} --gid app --no-create-home --home-dir /nonexistent app
ENV PATH="/opt/venv/bin:$PATH" \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HF_HOME=/opt/hf \
    HF_HUB_OFFLINE=1 \
    TRANSFORMERS_OFFLINE=1 \
    HF_HUB_DISABLE_TELEMETRY=1
COPY --from=builder /opt/venv /opt/venv
# 파일은 root 소유(읽기 전용)로 둔다. app 사용자는 읽기만 한다
COPY --from=model /opt/hf /opt/hf
WORKDIR /app
COPY app/ /app/app/
# Worker DB 마이그레이션: `alembic upgrade head` (docs/docker.md)
COPY alembic.ini /app/alembic.ini
COPY migrations/ /app/migrations/
USER app
EXPOSE 8000
HEALTHCHECK --interval=10s --timeout=3s --start-period=60s --retries=3 \
    CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=2)"]
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]

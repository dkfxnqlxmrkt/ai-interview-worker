"""환경변수 기반 설정. 키 목록은 CLAUDE.md "환경변수" 절과 맞춘다."""

from functools import lru_cache
from typing import Any, Literal

from pydantic import Field, SecretStr, ValidationInfo, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# 로컬 env 파일. 경로는 실행 디렉터리(레포 루트) 기준이다.
# 뒤 파일이 앞 파일을 덮어쓰므로 레포 .env(있으면)가 infra .env보다 우선이고,
# 실제 환경변수는 두 파일보다 우선이다. 없는 파일은 건너뛴다.
# infra .env의 다른 레포 키(JWT_PRIVATE_KEY 등)는 extra="ignore"로 무시한다.
ENV_FILES = ("../ai-interview-infra/.env", ".env")

# 꼬리질문 타임아웃 뒤 MAIN 대체에 남겨 둘 최소 시간(요청 데드라인 기준)
FOLLOW_UP_FALLBACK_MARGIN_SECONDS = 1.5


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=ENV_FILES,
        env_file_encoding="utf-8",
        extra="ignore",
        hide_input_in_errors=True,  # 검증 오류 메시지에 비밀번호가 섞여 나오지 않게 한다
    )

    service_name: str = "ai-worker"
    log_level: str = "INFO"

    # PostgreSQL (data-pipeline과 같은 키)
    db_host: str = "localhost"
    db_port: int = 5432
    db_name: str = "ai_interview"
    db_user: str = "ai_interview"
    db_password: SecretStr  # 필수. 없으면 설정 단계에서 바로 실패한다
    db_pool_min_size: int = 1
    db_pool_max_size: int = 5
    # DB 장애 시 15초 응답 한도를 넘기지 않도록 짧게 둔다
    db_pool_timeout_seconds: float = Field(default=3.0, gt=0, lt=15)
    db_statement_timeout_ms: int = Field(default=2000, gt=0)

    # Worker 전용 DB(지식 조회·LLM 게이트 조율, AIS-105). WORKER_DB_NAME이 없으면 나머지
    # WORKER_DB_*는 무시하고 지식·조율도 DB_*를 쓴다. HOST·PORT·PASSWORD는 없으면 DB_* 값.
    worker_db_name: str | None = None
    worker_db_user: str = "ai_interview_worker"
    worker_db_password: SecretStr | None = None
    worker_db_host: str | None = None
    worker_db_port: int | None = None

    # 임베딩: interview_knowledge 적재 모델과 같아야 한다 (contracts.md 3장 임베딩)
    embedding_model_name: str = "jhgan/ko-sroberta-multitask"

    # LLM
    llm_provider: Literal["ollama", "fake"] = "ollama"
    ollama_base_url: str = "http://localhost:11434"
    llm_model: str = "qwen2.5:3b"
    # 꼬리질문(동기 API) LLM 타임아웃. 요청 데드라인(request_deadline_seconds)보다 짧아야
    # 타임아웃 뒤 본질문(MAIN) 대체까지 데드라인 안에 끝난다(아래 검증).
    # CPU 소형 모델 실측: 축소 프롬프트(455~531토큰)로 7.6~13.4초 (2026-12-11, qwen2.5:3b)
    llm_timeout_seconds: float = Field(default=11.0, gt=0, lt=15)
    # 답변 채점(evaluate_answer)은 Kafka Consumer가 비동기로 호출하므로 15초 한도와 무관하다.
    # CPU 소형 모델 실측: 출력 ~180토큰, 9~22초 (2026-12-10, qwen2.5:3b, 12코어)
    llm_evaluation_timeout_seconds: float = Field(default=60.0, gt=0, le=300)
    # Ollama가 유휴 후 모델을 내리지 않도록 유지하는 시간 (Ollama keep_alive 형식, 예: "30m", "-1")
    llm_keep_alive: str = "30m"

    # RAG
    rag_candidate_limit: int = Field(default=10, ge=1, le=100)

    # 종합 리포트(generate_report)도 비동기. 출력이 채점보다 길다
    llm_report_timeout_seconds: float = Field(default=120.0, gt=0, le=600)

    # LLM 우선순위: CPU Ollama는 요청을 하나씩 처리하므로 채점이 돌면 꼬리질문이 타임아웃난다.
    # (실측 2026-12-10: 채점 1건과 동시이면 꼬리질문 8s 초과 → MAIN 대체)
    # 백그라운드 호출(채점·리포트)은 전체 Pod 합계 동시 N건(AIS-64, 대기 상한을 넘으면
    # 겹칠 수 있음), 꼬리질문이 처리 중이거나
    # 마지막 꼬리질문 뒤 quiet 초가 지나지 않았으면 시작을 미룬다.
    # answer.submitted 채점은 그 세션의 다음 질문 응답(/questions/next)이 끝나거나
    # 면접이 끝날 때까지 최대 session_wait 초를 기다린다(세션 대기, delay 미적용).
    # 리포트·리포트 워커 직접 채점은 시작 전 delay 초만 기다린다(다른 세션 꼬리질문 보호용).
    llm_background_concurrency: int = Field(default=1, ge=1)
    llm_background_delay_seconds: float = Field(default=3.0, ge=0)
    llm_background_quiet_seconds: float = Field(default=5.0, ge=0)
    llm_background_session_wait_seconds: float = Field(default=30.0, ge=0)
    # 꼬리질문 선점(AIS-51): 꼬리질문이 시작되면 실행 중인 채점·리포트 호출을 취소하고
    # 꼬리질문 뒤 처음부터 다시 실행한다. 처리 예산 보장은 데드라인 검사가 한다(메시지 처리
    # 데드라인까지 남은 예산에서 남은 작업 예약 시간을 뺀 값이 재실행 비용 상한보다 작으면
    # 선점하지 않음, app/llm/priority.py·app/core/deadline.py).
    # 이 값은 보조 안전장치: 호출 1건당 이 횟수까지 선점되면 끝까지 실행한다. 0이면 선점하지 않는다
    llm_background_max_preemptions: int = Field(default=3, ge=0)

    # 동기 질문 API 요청 전체 데드라인. Core API 응답 타임아웃(15초)보다 짧아야 한다
    request_deadline_seconds: float = Field(default=13.0, gt=0, lt=15)

    # Kafka (contracts.md 2장). 토픽은 Core API가 선언하므로 Worker는 만들지 않는다
    kafka_bootstrap_servers: str = "localhost:9092"
    # false면 Consumer·Producer를 띄우지 않는다 (질문 API만 실행할 때, 테스트)
    kafka_consumers_enabled: bool = True
    kafka_answer_consumer_group: str = "ai-answer-analyzer"
    kafka_report_consumer_group: str = "ai-report-generator"
    # 재시도: 1s → 2s → 4s, 최대 3회 후 <토픽>.dlq
    kafka_retry_initial_seconds: float = Field(default=1.0, ge=0)
    kafka_retry_multiplier: float = Field(default=2.0, ge=1)
    kafka_retry_max_attempts: int = Field(default=3, ge=0)
    # 리포트 생성(문항 직접 채점 + 리포트 LLM)이 몇 분 걸릴 수 있어 기본 5분보다 길게 둔다
    kafka_max_poll_interval_ms: int = Field(default=900_000, ge=60_000)
    # 메시지당 처리 예산: 첫 시도 시작부터 이 시간이 지나면 더 재시도하지 않고 DLQ로 보낸다.
    # Core API 분석 타임아웃(finished_at 기준 10분) 안에 끝내고, 같은 파티션의 다른 세션이
    # 오래 막히지 않게 한다
    kafka_message_budget_seconds: float = Field(default=480.0, gt=0)

    # 레이스 가드: PENDING·ANALYZING 문항을 기다리는 최대 시간과 확인 간격.
    # 대기 후에도 남은 PENDING·ANALYZING·FAILED 문항은 리포트 워커가 직접 채점한다
    report_pending_wait_seconds: float = Field(default=60.0, ge=0)
    report_pending_poll_seconds: float = Field(default=2.0, gt=0)

    @field_validator(
        "worker_db_name",
        "worker_db_user",
        "worker_db_password",
        "worker_db_host",
        "worker_db_port",
        mode="before",
    )
    @classmethod
    def _empty_worker_db_value_is_unset(cls, value: Any, info: ValidationInfo) -> Any:
        """compose의 `${WORKER_DB_NAME:-}`처럼 빈 문자열로 들어온 값은 없는 것으로 본다."""
        return cls.model_fields[info.field_name].default if value == "" else value

    def for_worker_db(self) -> "Settings":
        """`db_*`를 Worker DB 접속 값으로 바꾼 설정. `WORKER_DB_NAME`이 없으면 그대로다."""
        if self.worker_db_name is None:
            return self
        return self.model_copy(
            update={
                "db_name": self.worker_db_name,
                "db_user": self.worker_db_user,
                "db_password": self.worker_db_password or self.db_password,
                "db_host": self.worker_db_host or self.db_host,
                "db_port": self.worker_db_port or self.db_port,
            }
        )

    @model_validator(mode="after")
    def _llm_timeout_within_request_deadline(self) -> "Settings":
        """꼬리질문 타임아웃 뒤 MAIN 대체(임베딩·RAG 조회)까지 요청 데드라인 안에 끝나야 한다.

        대체 실측은 약 100ms지만 Ollama가 CPU를 점유하면 임베딩이 느려질 수 있어 여유를 둔다.
        """
        margin = self.request_deadline_seconds - self.llm_timeout_seconds
        if margin < FOLLOW_UP_FALLBACK_MARGIN_SECONDS:
            raise ValueError(
                "llm_timeout_seconds는 request_deadline_seconds보다 "
                f"{FOLLOW_UP_FALLBACK_MARGIN_SECONDS}초 이상 작아야 한다 "
                f"({self.llm_timeout_seconds}, {self.request_deadline_seconds})"
            )
        return self

    # 접속 문자열은 app/db/pool.py의 build_conninfo(이스케이프 처리)로 만든다.


@lru_cache
def get_settings() -> Settings:
    return Settings()

"""환경변수 기반 설정. 키 목록은 CLAUDE.md "환경변수" 절과 맞춘다."""

from functools import lru_cache
from typing import Literal

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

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

    # 임베딩: interview_knowledge 적재 모델과 같아야 한다 (contracts.md 3장 임베딩)
    embedding_model_name: str = "jhgan/ko-sroberta-multitask"

    # LLM
    llm_provider: Literal["ollama", "fake"] = "ollama"
    ollama_base_url: str = "http://localhost:11434"
    llm_model: str = "qwen2.5:3b"
    # Core API 응답 타임아웃(15초)보다 짧게 둔다
    llm_timeout_seconds: float = Field(default=8.0, gt=0, lt=15)
    # 답변 채점(evaluate_answer)은 Kafka Consumer가 비동기로 호출하므로 15초 한도와 무관하다.
    # CPU 소형 모델 실측: 출력 ~180토큰, 9~22초 (2026-12-10, qwen2.5:3b, 12코어)
    llm_evaluation_timeout_seconds: float = Field(default=60.0, gt=0, le=300)
    # Ollama가 유휴 후 모델을 내리지 않도록 유지하는 시간 (Ollama keep_alive 형식, 예: "30m", "-1")
    llm_keep_alive: str = "30m"

    # RAG
    rag_candidate_limit: int = Field(default=10, ge=1, le=100)

    # 종합 리포트(generate_report)도 비동기. 출력이 채점보다 길다
    llm_report_timeout_seconds: float = Field(default=120.0, gt=0, le=600)

    # LLM 우선순위: CPU Ollama는 요청을 하나씩 처리하므로 채점이 돌면 꼬리질문(8s)이 타임아웃난다.
    # (실측 2026-12-10: 채점 1건과 동시이면 꼬리질문 8s 초과 → MAIN 대체)
    # 백그라운드 호출(채점·리포트)은 프로세스당 동시 N건, 꼬리질문이 처리 중이거나
    # 마지막 꼬리질문 뒤 quiet 초가 지나지 않았으면 시작을 미룬다.
    # answer.submitted 채점은 그 세션의 다음 질문 응답(/questions/next)이 끝나거나
    # 면접이 끝날 때까지 최대 session_wait 초를 기다린다(세션 대기, delay 미적용).
    # 리포트·리포트 워커 직접 채점은 시작 전 delay 초만 기다린다(다른 세션 꼬리질문 보호용).
    llm_background_concurrency: int = Field(default=1, ge=1)
    llm_background_delay_seconds: float = Field(default=3.0, ge=0)
    llm_background_quiet_seconds: float = Field(default=5.0, ge=0)
    llm_background_session_wait_seconds: float = Field(default=30.0, ge=0)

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

    # 접속 문자열은 app/db/pool.py의 build_conninfo(이스케이프 처리)로 만든다.


@lru_cache
def get_settings() -> Settings:
    return Settings()

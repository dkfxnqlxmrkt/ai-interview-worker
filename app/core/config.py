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

    # RAG
    rag_candidate_limit: int = Field(default=10, ge=1, le=100)

    # 동기 질문 API 요청 전체 데드라인. Core API 응답 타임아웃(15초)보다 짧아야 한다
    request_deadline_seconds: float = Field(default=13.0, gt=0, lt=15)

    # 접속 문자열은 app/db/pool.py의 build_conninfo(이스케이프 처리)로 만든다.


@lru_cache
def get_settings() -> Settings:
    return Settings()

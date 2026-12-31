"""설정 기본값·관계 검증과 env 파일 우선순위.

꼬리질문 LLM 타임아웃은 요청 데드라인 안에 있어야 한다.
env 파일은 tmp_path의 가짜 파일만 쓴다(실제 infra .env를 읽지 않는다).
"""

from pathlib import Path

import pytest
from pydantic import ValidationError

from app.core.config import ENV_FILES, Settings

_DB_KEYS = ("DB_NAME", "DB_USER", "DB_PASSWORD", "DB_HOST", "DB_PORT")
_ENV_KEYS = (*_DB_KEYS, *(f"WORKER_{key}" for key in _DB_KEYS), "LLM_MODEL", "JWT_SECRET")


def test_default_follow_up_llm_timeout_is_11s_within_request_deadline():
    settings = Settings()
    assert Settings.model_fields["llm_timeout_seconds"].default == 11.0
    assert settings.llm_timeout_seconds < settings.request_deadline_seconds < 15


@pytest.mark.parametrize(
    ("llm_timeout", "deadline"), [(13.0, 13.0), (12.0, 10.0), (12.9, 13.0), (11.6, 13.0)]
)
def test_llm_timeout_without_fallback_margin_is_rejected(llm_timeout: float, deadline: float):
    with pytest.raises(ValidationError, match="request_deadline_seconds"):
        Settings(llm_timeout_seconds=llm_timeout, request_deadline_seconds=deadline)


def test_llm_timeout_with_exact_fallback_margin_is_accepted():
    settings = Settings(llm_timeout_seconds=11.5, request_deadline_seconds=13.0)
    assert settings.request_deadline_seconds - settings.llm_timeout_seconds == 1.5


@pytest.fixture
def env_dirs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, Path]:
    """워크스페이스 구조(infra·worker 형제 폴더)를 흉내 내고 레포 폴더로 이동한다."""
    infra = tmp_path / "ai-interview-infra"
    repo = tmp_path / "ai-interview-worker"
    infra.mkdir()
    repo.mkdir()
    monkeypatch.chdir(repo)
    for key in _ENV_KEYS:
        monkeypatch.delenv(key, raising=False)
    return infra, repo


def test_env_files_are_infra_then_repo():
    assert ENV_FILES == ("../ai-interview-infra/.env", ".env")


def test_tests_do_not_read_env_files_by_default():
    # tests/conftest.py가 끈다. 개발자 PC의 infra .env가 테스트 결과를 바꾸지 않게 한다
    assert Settings.model_config["env_file"] is None


def test_infra_env_alone_is_enough_and_unknown_keys_are_ignored(env_dirs: tuple[Path, Path]):
    infra, _ = env_dirs
    (infra / ".env").write_text(
        "DB_NAME=ai_interview\nDB_USER=infra_user\nDB_PASSWORD=infra-pw\n"
        "JWT_SECRET=backend-only\nGOOGLE_CLIENT_ID=backend-only\n",
        encoding="utf-8",
    )
    settings = Settings(_env_file=ENV_FILES)
    assert settings.worker_db_password.get_secret_value() == "infra-pw"
    assert not hasattr(settings, "jwt_secret")


def test_repo_env_overrides_infra_env(env_dirs: tuple[Path, Path]):
    infra, repo = env_dirs
    (infra / ".env").write_text(
        "WORKER_DB_NAME=infra_db\nDB_PASSWORD=infra-pw\nLLM_MODEL=infra-model\n", encoding="utf-8"
    )
    (repo / ".env").write_text("LLM_MODEL=repo-model\n", encoding="utf-8")
    settings = Settings(_env_file=ENV_FILES)
    assert settings.llm_model == "repo-model"
    assert settings.worker_db_name == "infra_db"
    assert settings.worker_db_password.get_secret_value() == "infra-pw"


def test_environment_variable_overrides_both_env_files(
    env_dirs: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
):
    infra, repo = env_dirs
    (infra / ".env").write_text("DB_PASSWORD=infra-pw\nLLM_MODEL=infra-model\n", encoding="utf-8")
    (repo / ".env").write_text("LLM_MODEL=repo-model\n", encoding="utf-8")
    monkeypatch.setenv("LLM_MODEL", "env-model")
    monkeypatch.setenv("DB_PASSWORD", "env-pw")
    settings = Settings(_env_file=ENV_FILES)
    assert settings.llm_model == "env-model"
    assert settings.worker_db_password.get_secret_value() == "env-pw"


def test_missing_env_files_fall_back_to_environment(
    env_dirs: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setenv("DB_PASSWORD", "env-pw")
    settings = Settings(_env_file=ENV_FILES)
    assert settings.worker_db_password.get_secret_value() == "env-pw"
    assert settings.worker_db_name == "ai_interview_worker"


# --- DB 접속 규칙 ------------------------------------------------------------------------


def _db(settings: Settings) -> tuple:
    return (
        settings.worker_db_name,
        settings.worker_db_user,
        settings.worker_db_password.get_secret_value(),
        settings.worker_db_host,
        settings.worker_db_port,
    )


# DB_NAME·DB_USER는 다른 서비스 것이라 읽지 않는다. 나머지는 WORKER_DB_*가 없을 때만 쓴다
SHARED_DB = {
    "DB_NAME": "ai_interview",
    "DB_USER": "app",
    "DB_PASSWORD": "pw",
    "DB_HOST": "pg",
    "DB_PORT": "5433",
}
WORKER_DB = {
    "WORKER_DB_NAME": "worker",
    "WORKER_DB_USER": "w",
    "WORKER_DB_PASSWORD": "wpw",
    "WORKER_DB_HOST": "wpg",
    "WORKER_DB_PORT": "6000",
}
DEFAULT_NAME = "ai_interview_worker"


@pytest.mark.parametrize(
    ("env", "expected"),
    [
        ({"WORKER_DB_PASSWORD": "wpw"}, (DEFAULT_NAME, DEFAULT_NAME, "wpw", "localhost", 5432)),
        (SHARED_DB, (DEFAULT_NAME, DEFAULT_NAME, "pw", "pg", 5433)),
        (WORKER_DB, ("worker", "w", "wpw", "wpg", 6000)),
        ({**SHARED_DB, **WORKER_DB}, ("worker", "w", "wpw", "wpg", 6000)),
        # 빈 값은 없는 것과 같다
        (
            {**SHARED_DB, **dict.fromkeys(WORKER_DB, "")},
            (DEFAULT_NAME, DEFAULT_NAME, "pw", "pg", 5433),
        ),
        (
            {"WORKER_DB_PASSWORD": "wpw", "DB_PASSWORD": "", "DB_HOST": "", "DB_PORT": ""},
            (DEFAULT_NAME, DEFAULT_NAME, "wpw", "localhost", 5432),
        ),
    ],
    ids=["defaults", "shared", "worker", "worker-first", "empty-worker", "empty-shared"],
)
def test_db_connection_rules(env_dirs, monkeypatch: pytest.MonkeyPatch, env, expected):
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    assert _db(Settings()) == expected


@pytest.mark.parametrize("env", [{}, {"DB_PASSWORD": "", "WORKER_DB_PASSWORD": ""}])
def test_db_password_is_required(env_dirs, monkeypatch: pytest.MonkeyPatch, env):
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    with pytest.raises(ValidationError, match="WORKER_DB_PASSWORD"):
        Settings()


def test_interview_db_is_rejected_without_showing_values(env_dirs, monkeypatch):
    monkeypatch.setenv("WORKER_DB_NAME", "ai_interview")
    monkeypatch.setenv("WORKER_DB_PASSWORD", "worker-secret")
    with pytest.raises(ValidationError, match="WORKER_DB_NAME") as error:
        Settings()
    assert "worker-secret" not in str(error.value)

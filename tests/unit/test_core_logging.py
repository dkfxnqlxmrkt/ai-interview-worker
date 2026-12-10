import io
import json
import logging
import re

import pytest

from app.core.config import Settings
from app.core.logging import configure_logging
from app.core.trace import bind_trace_id


@pytest.fixture
def json_logs():
    root = logging.getLogger()
    saved_handlers, saved_level = list(root.handlers), root.level
    configure_logging(Settings(service_name="ai-worker", log_level="INFO"))
    configure_logging(Settings(service_name="ai-worker", log_level="INFO"))  # 중복 호출

    ours = [h for h in root.handlers if h not in saved_handlers]
    assert len(ours) == 1
    stream = io.StringIO()
    ours[0].setStream(stream)

    def read() -> list[dict]:
        out = stream.getvalue()
        return [json.loads(line) for line in out.splitlines() if line.strip()]

    yield read
    root.handlers[:] = saved_handlers
    root.setLevel(saved_level)


def test_log_line_is_json_with_contract_fields(json_logs) -> None:
    with bind_trace_id("9f8e7d6c5b4a3210"):
        logging.getLogger("app.test").info("hello", extra={"sessionId": 1024})

    [line] = json_logs()
    assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}\+09:00", line["timestamp"])
    assert line["level"] == "INFO"
    assert line["service"] == "ai-worker"
    assert line["traceId"] == "9f8e7d6c5b4a3210"
    assert line["logger"] == "app.test"
    assert line["message"] == "hello"
    assert line["sessionId"] == 1024
    assert "dlqTopic" not in line


def test_trace_id_null_outside_context_and_exc_info(json_logs) -> None:
    try:
        raise ValueError("boom")
    except ValueError:
        logging.getLogger("app.test").exception("failed")

    [line] = json_logs()
    assert line["traceId"] is None
    assert line["level"] == "ERROR"
    assert "ValueError: boom" in line["exc_info"]


def test_uvicorn_logs_go_through_root_handler(json_logs) -> None:
    logging.getLogger("uvicorn.error").info("started", extra={"color_message": "\x1b[1mstarted"})

    [line] = json_logs()
    assert line["logger"] == "uvicorn.error"
    assert "color_message" not in line
    assert not logging.getLogger("uvicorn.error").handlers

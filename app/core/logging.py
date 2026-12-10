"""stdout JSON 한 줄 로깅 (contracts.md 4장).

출력 필드: timestamp(+09:00, 밀리초), level, service, traceId, logger, message,
그리고 `extra=`로 넘긴 필드(최상위). 예외는 `exc_info`.
`dlqTopic`은 자동으로 넣지 않는다 — DLQ 적재 로그에서만 extra로 넘긴다.
"""

import logging
import sys
from datetime import datetime, timedelta, timezone
from typing import Any

from pythonjsonlogger.core import RESERVED_ATTRS
from pythonjsonlogger.json import JsonFormatter

from app.core.config import Settings
from app.core.trace import get_trace_id

# 한국은 서머타임이 없어 고정 오프셋으로 충분하다 (tzdata 불필요)
KST = timezone(timedelta(hours=9), "Asia/Seoul")

UVICORN_LOGGERS = ("uvicorn", "uvicorn.error", "uvicorn.access")

# uvicorn이 extra로 넣는 ANSI 색상 메시지는 출력하지 않는다
_EXTRA_RESERVED = ("color_message",)

# configure_logging이 붙인 핸들러 표시. 중복 호출 시 이 핸들러만 교체한다.
_HANDLER_MARK = "_ai_worker_json_handler"


class WorkerJsonFormatter(JsonFormatter):
    def __init__(self, service_name: str) -> None:
        super().__init__(
            "%(message)s",
            reserved_attrs=[*RESERVED_ATTRS, *_EXTRA_RESERVED],
            json_ensure_ascii=False,
        )
        self.service_name = service_name

    def add_fields(
        self,
        log_data: dict[str, Any],
        record: logging.LogRecord,
        message_dict: dict[str, Any],
    ) -> None:
        # 고정 필드를 먼저 넣어 출력 순서를 맞춘다. extra로 같은 키를 주면 extra가 우선한다.
        log_data["timestamp"] = format_timestamp(record.created)
        log_data["level"] = record.levelname
        log_data["service"] = self.service_name
        log_data["traceId"] = get_trace_id()
        log_data["logger"] = record.name
        super().add_fields(log_data, record, message_dict)


def format_timestamp(created: float) -> str:
    """예: 2026-12-03T12:15:00.123+09:00"""
    return datetime.fromtimestamp(created, tz=KST).isoformat(timespec="milliseconds")


def configure_logging(settings: Settings) -> None:
    """루트 로거에 stdout JSON 핸들러를 하나 붙이고 uvicorn 로거를 루트로 보낸다.

    여러 번 호출해도 이 함수가 붙인 핸들러는 하나만 남는다.
    """
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(WorkerJsonFormatter(settings.service_name))
    setattr(handler, _HANDLER_MARK, True)

    root = logging.getLogger()
    for existing in list(root.handlers):
        if getattr(existing, _HANDLER_MARK, False):
            root.removeHandler(existing)
    root.addHandler(handler)
    root.setLevel(settings.log_level.upper())

    for name in UVICORN_LOGGERS:
        uvicorn_logger = logging.getLogger(name)
        uvicorn_logger.handlers.clear()
        uvicorn_logger.propagate = True

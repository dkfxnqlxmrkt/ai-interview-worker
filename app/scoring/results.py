"""서비스 처리 결과. Consumer(작업 단위 3)가 이 값으로 발행·오프셋 커밋을 결정한다."""

from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum

from app.consumers.events import ReportGeneratedPayload


class Outcome(StrEnum):
    PROCESSED = "PROCESSED"  # 이번 처리로 DB에 반영했다
    DUPLICATE = "DUPLICATE"  # processed_events에 이미 있다 (중복 이벤트)
    SKIPPED = "SKIPPED"  # 처리할 것이 없다 (이미 채점됨·SKIPPED 문항·다른 쪽이 인수·세션 삭제)
    REPUBLISH = "REPUBLISH"  # 이미 반영돼 있으나 report.generated는 다시 발행해야 한다


@dataclass(frozen=True)
class AnswerScoringResult:
    outcome: Outcome
    qa_log_id: int
    score: Decimal | None = None


@dataclass(frozen=True)
class ReportProcessingResult:
    """publication이 있으면 Consumer가 DB 커밋 후 report.generated로 발행한다."""

    outcome: Outcome
    session_id: int
    publication: ReportGeneratedPayload | None = None

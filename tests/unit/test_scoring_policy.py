"""app/scoring/policy.py, race_guard.py 순수 로직 단위 테스트 (DB·Kafka·LLM 없음)."""

from decimal import Decimal

import pytest

from app.consumers.events import InvalidEventError
from app.db.interview_repository import IncompleteReportError, QaLogForScoring, QaLogRow
from app.llm.base import EmotionCategory, IntentCategory, IntentTag
from app.questions.policy import ANSWER_MAX_CHARS
from app.scoring.policy import (
    DeadLetterAction,
    ReportNotReadyError,
    already_reported,
    build_evaluation_request,
    build_report_request,
    compute_total_score,
    count_emotions,
    count_intents,
    dead_letter_action,
    direct_scoring_targets,
    map_intent_tags,
    needs_republish,
    score_as_float,
    scored_items,
    should_score_answer,
    split_answer_sentences,
    to_score_decimal,
    unscored_active_items,
    validate_report_session,
    waiting_items,
)
from app.scoring.race_guard import wait_for_pending
from tests.fakes import make_item


def qa(
    idx: int,
    status: str,
    *,
    step: int | None = None,
    score: str | None = None,
    answer: str | None = "답변",
    feedback: str | None = "피드백",
) -> QaLogRow:
    return QaLogRow(
        idx=idx,
        session_idx=1,
        step=step if step is not None else idx,
        question_type="MAIN",
        question_text=f"질문 {idx}",
        answer_text=answer,
        score=Decimal(score) if score is not None else None,
        ai_feedback=feedback,
        analysis_status=status,
    )


# --- 상태 분기 ---


@pytest.mark.parametrize(
    ("status", "expected"),
    [
        ("PENDING", True),
        ("ANALYZING", True),
        ("FAILED", True),
        ("COMPLETED", False),
        ("SKIPPED", False),
    ],
)
def test_should_score_answer(status, expected):
    assert should_score_answer(status) is expected


@pytest.mark.parametrize("status", ["ANALYZING", "FAILED", "COMPLETED"])
def test_validate_report_session_accepts(status):
    validate_report_session(status)


@pytest.mark.parametrize("status", ["IN_PROGRESS", "UNKNOWN"])
def test_validate_report_session_rejects(status):
    with pytest.raises(InvalidEventError):
        validate_report_session(status)


@pytest.mark.parametrize(
    ("status", "has_report", "expected"),
    [
        ("COMPLETED", True, True),
        ("COMPLETED", False, False),
        ("ANALYZING", True, False),
        ("FAILED", True, False),
    ],
)
def test_needs_republish(status, has_report, expected):
    assert needs_republish(status, has_report) is expected


# --- 레이스 가드 대상 선택 ---


def test_waiting_items_excludes_skipped_completed_failed():
    items = [
        qa(1, "PENDING"),
        qa(2, "ANALYZING"),
        qa(3, "COMPLETED", score="80"),
        qa(4, "FAILED"),
        qa(5, "SKIPPED"),
    ]
    assert [item.idx for item in waiting_items(items)] == [1, 2]


def test_direct_scoring_targets_sorted_by_step_without_skipped():
    items = [
        qa(1, "FAILED", step=3),
        qa(2, "COMPLETED", step=1, score="70"),
        qa(3, "PENDING", step=2),
        qa(4, "SKIPPED", step=4),
        qa(5, "ANALYZING", step=5),
    ]
    assert [item.idx for item in direct_scoring_targets(items)] == [3, 1, 5]


def test_scored_items_requires_completed_with_score():
    items = [
        qa(1, "COMPLETED", step=2, score="70"),
        qa(2, "COMPLETED", step=1, score="90"),
        qa(3, "COMPLETED", step=3, score=None),
        qa(4, "SKIPPED"),
        qa(5, "FAILED"),
    ]
    assert [item.idx for item in scored_items(items)] == [2, 1]
    assert [item.idx for item in unscored_active_items(items)] == [3, 5]


# --- 점수 ---


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (85.555, "85.56"),
        (85.554, "85.55"),
        (0, "0.00"),
        (100, "100.00"),
        (Decimal("12.345"), "12.35"),
    ],
)
def test_to_score_decimal_rounds_half_up(value, expected):
    assert to_score_decimal(value) == Decimal(expected)


@pytest.mark.parametrize("value", [-0.01, 100.01, float("nan")])
def test_to_score_decimal_rejects_out_of_range(value):
    with pytest.raises(ValueError):
        to_score_decimal(value)


def test_compute_total_score_average_half_up():
    # (80 + 90 + 85.01) / 3 = 85.003333 → 85.00
    assert compute_total_score([Decimal("80"), Decimal("90"), Decimal("85.01")]) == Decimal("85.00")
    # (70.01 + 70.00) / 2 = 70.005 → 70.01 (HALF_UP. 이진 부동소수점이면 70.00이 될 수 있다)
    assert compute_total_score([Decimal("70.01"), Decimal("70.00")]) == Decimal("70.01")
    assert compute_total_score([70.01, 70.0]) == Decimal("70.01")


def test_compute_total_score_empty_raises():
    with pytest.raises(ReportNotReadyError):
        compute_total_score([])


def test_score_as_float():
    assert score_as_float(Decimal("85.50")) == 85.5
    assert score_as_float(Decimal("0.00")) == 0.0


def test_score_as_float_rejects_null_score():
    """report.generated(COMPLETED)의 totalScore는 null일 수 없다 (AIS-67)."""
    with pytest.raises(IncompleteReportError):
        score_as_float(None)


# --- LLM 요청 구성 ---


def scoring_row(answer: str | None) -> QaLogForScoring:
    return QaLogForScoring(
        idx=10,
        session_idx=1,
        step=1,
        question_type="MAIN",
        question_text="DB 질문",
        answer_text=answer,
        analysis_status="PENDING",
        occupation="ICT",
        experience="NEW",
    )


def test_build_evaluation_request_truncates_and_handles_null_answer():
    long = build_evaluation_request(scoring_row("가" * (ANSWER_MAX_CHARS + 50)), None)
    assert len(long.answer_text) == ANSWER_MAX_CHARS
    assert long.question_text == "DB 질문"
    assert long.ideal_answer is None
    assert build_evaluation_request(scoring_row("답"), make_item(3)).ideal_answer == "모범 답안 3"

    assert build_evaluation_request(scoring_row(None), None).answer_text == ""


def test_build_report_request():
    items = [qa(1, "COMPLETED", score="80.50", answer=None, feedback=None)]
    request = build_report_request("ICT", "NEW", items)
    assert request.items[0].score == 80.5
    assert request.items[0].answer_text == ""
    assert request.items[0].feedback == ""
    with pytest.raises(ReportNotReadyError):
        build_report_request("ICT", "NEW", [])


# --- 대기 루프 ---


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


async def test_wait_for_pending_returns_immediately_when_nothing_pending():
    clock = FakeClock()

    async def fetch():
        return [qa(1, "COMPLETED", score="80"), qa(2, "FAILED"), qa(3, "SKIPPED")]

    items = await wait_for_pending(
        fetch, wait_seconds=60, poll_seconds=2, clock=clock, sleep=clock.sleep
    )
    assert len(items) == 3
    assert clock.sleeps == []


async def test_wait_for_pending_stops_when_items_finish():
    clock = FakeClock()
    calls = 0

    async def fetch():
        nonlocal calls
        calls += 1
        return [qa(1, "ANALYZING" if calls < 3 else "COMPLETED", score="80")]

    items = await wait_for_pending(
        fetch, wait_seconds=60, poll_seconds=2, clock=clock, sleep=clock.sleep
    )
    assert items[0].analysis_status == "COMPLETED"
    assert clock.sleeps == [2, 2]


async def test_wait_for_pending_gives_up_after_deadline():
    clock = FakeClock()

    async def fetch():
        return [qa(1, "PENDING")]

    items = await wait_for_pending(
        fetch, wait_seconds=5, poll_seconds=2, clock=clock, sleep=clock.sleep
    )
    assert items[0].analysis_status == "PENDING"
    assert clock.sleeps == [2, 2, 1]  # 마지막 간격은 남은 시간만큼
    assert clock.now == 5


async def test_wait_for_pending_zero_wait_does_not_sleep():
    clock = FakeClock()

    async def fetch():
        return [qa(1, "PENDING")]

    await wait_for_pending(fetch, wait_seconds=0, poll_seconds=2, clock=clock, sleep=clock.sleep)
    assert clock.sleeps == []


# --- 알림 정책 -----------------------------------------------------------------


@pytest.mark.parametrize(
    ("status", "has_report", "expected"),
    [
        ("COMPLETED", True, True),
        ("COMPLETED", False, False),
        ("FAILED", True, False),  # 타임아웃 복구 → 전환 후 발행
        ("ANALYZING", True, False),  # Core API 재발행 → 전환 후 발행
        ("ANALYZING", False, False),
    ],
)
def test_already_reported(status, has_report, expected):
    assert already_reported(status, has_report) is expected


@pytest.mark.parametrize(
    ("status", "failed_now", "has_report", "expected"),
    [
        (None, True, False, DeadLetterAction.PUBLISH_FAILED),  # ANALYZING → FAILED 전환
        ("FAILED", False, False, DeadLetterAction.PUBLISH_FAILED),  # 이미 FAILED(타임아웃)
        ("COMPLETED", False, True, DeadLetterAction.PUBLISH_COMPLETED),  # 발행만 실패
        ("COMPLETED", False, False, DeadLetterAction.NONE),
        (None, False, False, DeadLetterAction.NONE),  # 세션 없음
        ("IN_PROGRESS", False, False, DeadLetterAction.NONE),
        ("ANALYZING", False, False, DeadLetterAction.RETRY),  # 조건부 갱신과 경합
        ("UNKNOWN", False, False, DeadLetterAction.NONE),
    ],
)
def test_dead_letter_action(status, failed_now, has_report, expected):
    assert dead_letter_action(status, failed_now=failed_now, has_report=has_report) is expected


# --- 답변 태그 (AIS-46) ---


def test_split_and_map_intent_tags_by_sentence_number():
    sentences = split_answer_sentences(
        "저는  팀 프로젝트에서\n갈등을 조율했습니다. 결과가 좋았습니다."
    )
    assert sentences == ["저는 팀 프로젝트에서", "갈등을 조율했습니다.", "결과가 좋았습니다."]
    tags = [
        IntentTag(sentence=2, category=IntentCategory.PERSONALITY),
        IntentTag(sentence=2, category=IntentCategory.PERSONALITY),  # 중복
        IntentTag(sentence=4, category=IntentCategory.TECHNOLOGY),  # 범위 밖
    ]
    assert map_intent_tags(tags, sentences) == [
        {"text": "갈등을 조율했습니다.", "expression": "", "category": "personality"}
    ]
    assert map_intent_tags(tags, split_answer_sentences("   ")) == []


def test_count_tags_treats_null_and_invalid_as_empty():
    rows = [
        QaLogRow(
            idx=1,
            session_idx=1,
            step=1,
            question_type="MAIN",
            question_text="q",
            answer_text="a",
            score=Decimal(50),
            ai_feedback="f",
            analysis_status="COMPLETED",
            answer_intents=[{"category": "technology"}, {"category": "nope"}, "x"],
            answer_emotions=None,
        ),
        qa(2, "COMPLETED", score="60"),
    ]
    assert count_intents(rows)[IntentCategory.TECHNOLOGY] == 1
    assert sum(count_intents(rows).values()) == 1
    assert set(count_emotions(rows).values()) == {0}
    request = build_report_request("ICT", "NEW", rows)
    assert request.intent_counts[IntentCategory.TECHNOLOGY] == 1
    assert request.emotion_counts == {}
    assert EmotionCategory.NEUTRAL not in request.emotion_counts

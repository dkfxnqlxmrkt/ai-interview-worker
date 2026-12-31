"""AIS-46 답변 의도·감정 태그 저장·집계를 실제 PostgreSQL(backend Flyway 스키마)에서 검증한다.

LLM은 답변 문장 목록의 번호를 고르고, 저장 text는 DB 답변을 나눈 원문 문장이다.

answer.submitted 처리(AnswerScoringService)와 리포트 워커 직접 채점 경로(ReportService)가
같은 형식 `[{"text","expression":"","category"}]`로 interview_qa_logs.answer_intents·
answer_emotions에 저장하는지, 태그가 없으면 NULL이 아니라 `[]`인지 확인한다.
"""

import json
import uuid
from decimal import Decimal

import psycopg
import pytest

from app.db.interview_repository import PgInterviewRepository
from app.llm.base import (
    AnswerEvaluation,
    CategoryScores,
    EmotionCategory,
    EmotionTag,
    IntentCategory,
    IntentTag,
    ReportResult,
)
from app.llm.fake import FakeLLMAdapter
from app.scoring.answer_service import AnswerScoringService
from app.scoring.results import Outcome
from tests.fakes import FakeRepository
from tests.integration.test_interview_repository_pg import (
    FakeClock,
    answer_payload,
    completed_payload,
    fetch_one,
    qa_state,
    report_service,
    seed_session,
)

pytestmark = pytest.mark.integration

ANSWER = "저는 협업을 중요하게 생각합니다. 갈등이 생기면 먼저 대화를 합니다."
S1 = "저는 협업을 중요하게 생각합니다."
S2 = "갈등이 생기면 먼저 대화를 합니다."


@pytest.fixture
def repo(pool) -> PgInterviewRepository:
    return PgInterviewRepository(pool)


def tags_of(conninfo: str, qa_idx: int):
    return fetch_one(
        conninfo,
        "SELECT answer_intents, answer_emotions FROM interview_qa_logs WHERE idx = %s",
        (qa_idx,),
    )


class TaggingLLM:
    """채점은 주어진 evaluation(태그 포함)을 돌려주고, 리포트 요청을 기록한다."""

    def __init__(self, evaluation: AnswerEvaluation) -> None:
        self.evaluation = evaluation
        self.report_calls = []

    async def generate_follow_up(self, request):  # pragma: no cover
        raise NotImplementedError

    async def evaluate_answer(self, request):
        return self.evaluation

    async def generate_report(self, request):
        self.report_calls.append(request)
        return ReportResult(
            category_scores=CategoryScores(expertise=81.5, logic=70, communication=90, attitude=88),
            overall_feedback="총평",
            strengths=["강점1"],
            weaknesses=["약점1"],
        )

    async def aclose(self) -> None:
        return None


def tagged_evaluation() -> AnswerEvaluation:
    return AnswerEvaluation(
        score=75,
        feedback="피드백",
        summary="요약",
        intents=[
            IntentTag(sentence=1, category=IntentCategory.PERSONALITY),
            IntentTag(sentence=9, category=IntentCategory.TECHNOLOGY),  # 범위 밖 번호
        ],
        emotions=[EmotionTag(sentence=2, category=EmotionCategory.POSITIVE)],
    )


# --- DoD 1: answer.submitted 처리 후 저장 -----------------------------------------


async def test_answer_submitted_stores_tags_in_contract_format(repo, postgres):
    user_idx, session_idx, [qa_idx] = seed_session(postgres.conninfo, ["PENDING"], answers=[ANSWER])
    result = await AnswerScoringService(repo, FakeRepository([]), FakeLLMAdapter()).process(
        uuid.uuid4(), answer_payload(session_idx, qa_idx, user_idx)
    )
    assert result.outcome == Outcome.PROCESSED
    intents, emotions = tags_of(postgres.conninfo, qa_idx)
    # FakeLLMAdapter: 1번 문장을 background·neutral로 태깅
    assert intents == [{"text": S1, "expression": "", "category": "background"}]
    assert emotions == [{"text": S1, "expression": "", "category": "neutral"}]


async def test_answer_submitted_maps_numbers_and_drops_out_of_range(repo, postgres):
    user_idx, session_idx, [qa_idx] = seed_session(postgres.conninfo, ["PENDING"], answers=[ANSWER])
    await AnswerScoringService(repo, FakeRepository([]), TaggingLLM(tagged_evaluation())).process(
        uuid.uuid4(), answer_payload(session_idx, qa_idx, user_idx)
    )
    intents, emotions = tags_of(postgres.conninfo, qa_idx)
    assert intents == [{"text": S1, "expression": "", "category": "personality"}]
    assert emotions == [{"text": S2, "expression": "", "category": "positive"}]


async def test_answer_without_tags_stores_empty_array_not_null(repo, postgres):
    user_idx, session_idx, [qa_idx] = seed_session(postgres.conninfo, ["PENDING"], answers=[ANSWER])
    evaluation = AnswerEvaluation(score=60, feedback="피드백", summary="요약")
    await AnswerScoringService(repo, FakeRepository([]), TaggingLLM(evaluation)).process(
        uuid.uuid4(), answer_payload(session_idx, qa_idx, user_idx)
    )
    # JSONB를 텍스트로 읽어 SQL NULL과 JSON null, []를 구분한다
    row = fetch_one(
        postgres.conninfo,
        "SELECT answer_intents IS NULL, answer_intents::text, answer_emotions IS NULL, "
        "answer_emotions::text FROM interview_qa_logs WHERE idx = %s",
        (qa_idx,),
    )
    assert row == (False, "[]", False, "[]")


@pytest.mark.parametrize("answer", ["", None])
async def test_no_answer_stores_empty_tag_arrays(repo, postgres, answer):
    user_idx, session_idx, [qa_idx] = seed_session(postgres.conninfo, ["PENDING"], answers=[answer])
    # 무응답에 LLM이 태그를 지어내도 저장하지 않는다
    await AnswerScoringService(repo, FakeRepository([]), TaggingLLM(tagged_evaluation())).process(
        uuid.uuid4(), answer_payload(session_idx, qa_idx, user_idx)
    )
    assert tags_of(postgres.conninfo, qa_idx) == ([], [])
    assert qa_state(postgres.conninfo, qa_idx)[0] == "COMPLETED"


async def test_fake_llm_no_answer_stores_empty_arrays(repo, postgres):
    user_idx, session_idx, [qa_idx] = seed_session(postgres.conninfo, ["PENDING"], answers=[""])
    await AnswerScoringService(repo, FakeRepository([]), FakeLLMAdapter()).process(
        uuid.uuid4(), answer_payload(session_idx, qa_idx, user_idx)
    )
    assert tags_of(postgres.conninfo, qa_idx) == ([], [])


# --- DoD 3: 잘못된 태그 출력에도 점수·피드백 저장 -----------------------------------


async def test_garbage_tag_output_still_saves_score_and_feedback(repo, postgres):
    from app.llm.parsing import parse_llm_json

    evaluation = parse_llm_json(
        json.dumps(
            {
                "score": 88.5,
                "feedback": "좋은 답변",
                "summary": "요약문",
                "intents": "personality",
                "emotions": [1, {"sentence": 2, "category": "happy"}],
            }
        ),
        AnswerEvaluation,
    )
    user_idx, session_idx, [qa_idx] = seed_session(postgres.conninfo, ["PENDING"], answers=[ANSWER])
    await AnswerScoringService(repo, FakeRepository([]), TaggingLLM(evaluation)).process(
        uuid.uuid4(), answer_payload(session_idx, qa_idx, user_idx)
    )
    assert qa_state(postgres.conninfo, qa_idx) == (
        "COMPLETED",
        Decimal("88.50"),
        "좋은 답변",
        "요약문",
    )
    assert tags_of(postgres.conninfo, qa_idx) == ([], [])


# --- Worker는 질문 쪽 태그 컬럼을 쓰지 않는다 -------------------------------------


async def test_question_tag_columns_are_not_touched(repo, postgres):
    user_idx, session_idx, [qa_idx] = seed_session(postgres.conninfo, ["PENDING"], answers=[ANSWER])
    with psycopg.connect(postgres.conninfo, autocommit=True) as conn:
        conn.execute(
            "UPDATE interview_qa_logs SET question_intents = %s::jsonb, "
            "question_emotions = %s::jsonb WHERE idx = %s",
            ('[{"text":"q","expression":"","category":"etc"}]', "[]", qa_idx),
        )
    await AnswerScoringService(repo, FakeRepository([]), TaggingLLM(tagged_evaluation())).process(
        uuid.uuid4(), answer_payload(session_idx, qa_idx, user_idx)
    )
    row = fetch_one(
        postgres.conninfo,
        "SELECT question_intents, question_emotions FROM interview_qa_logs WHERE idx = %s",
        (qa_idx,),
    )
    assert row == ([{"text": "q", "expression": "", "category": "etc"}], [])


# --- DoD 5: 리포트 워커 직접 채점·집계 --------------------------------------------


async def test_report_worker_direct_scoring_saves_tags_and_aggregates_distribution(repo, postgres):
    """직접 채점한 문항(PENDING)의 태그도 저장되고, 이미 COMPLETED인 문항 태그와 함께 집계된다."""
    user_idx, session_idx, qa = seed_session(
        postgres.conninfo, ["PENDING", "COMPLETED"], answers=[ANSWER, "다른 답변입니다."]
    )
    with psycopg.connect(postgres.conninfo, autocommit=True) as conn:
        conn.execute(
            "UPDATE interview_qa_logs SET score = 90, ai_feedback = 'fb', "
            "answer_intents = %s::jsonb, answer_emotions = %s::jsonb WHERE idx = %s",
            (
                '[{"text":"다른 답변입니다.","expression":"","category":"technology"}]',
                '[{"text":"다른 답변입니다.","expression":"","category":"negative"}]',
                qa[1],
            ),
        )
    llm = TaggingLLM(tagged_evaluation())
    clock = FakeClock()
    result = await report_service(repo, llm, clock, wait=0.0).process(
        uuid.uuid4(), completed_payload(session_idx, user_idx, 2)
    )
    assert result.outcome == Outcome.PROCESSED
    assert tags_of(postgres.conninfo, qa[0]) == (
        [{"text": S1, "expression": "", "category": "personality"}],
        [{"text": S2, "expression": "", "category": "positive"}],
    )
    request = llm.report_calls[0]
    assert request.intent_counts[IntentCategory.PERSONALITY] == 1
    assert request.intent_counts[IntentCategory.TECHNOLOGY] == 1
    assert request.emotion_counts[EmotionCategory.POSITIVE] == 1
    assert request.emotion_counts[EmotionCategory.NEGATIVE] == 1


async def test_report_without_any_tags_has_empty_counts_and_unchanged_report_row(repo, postgres):
    user_idx, session_idx, qa = seed_session(postgres.conninfo, ["PENDING", "PENDING"])
    for idx in qa:
        with psycopg.connect(postgres.conninfo, autocommit=True) as conn:
            conn.execute(
                "UPDATE interview_qa_logs SET analysis_status = 'COMPLETED', score = 80, "
                "ai_feedback = 'fb' WHERE idx = %s",
                (idx,),
            )
    llm = TaggingLLM(AnswerEvaluation(score=1, feedback="f", summary="s"))
    result = await report_service(repo, llm).process(
        uuid.uuid4(), completed_payload(session_idx, user_idx, 2)
    )
    request = llm.report_calls[0]
    assert request.intent_counts == {} and request.emotion_counts == {}
    # 리포트 저장 값·발행 정보는 태그와 무관하다 (기존 계약)
    report = await repo.get_report(session_idx)
    assert report.total_score == Decimal("80.00")
    assert result.publication.total_score == 80.0
    row = fetch_one(
        postgres.conninfo,
        "SELECT overall_feedback, strengths, weaknesses FROM interview_reports "
        "WHERE session_idx = %s",
        (session_idx,),
    )
    assert row == ("총평", ["강점1"], ["약점1"])

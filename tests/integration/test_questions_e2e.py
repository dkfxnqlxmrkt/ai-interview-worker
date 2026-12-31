"""엔드투엔드: 실제 lifespan(DB 풀 → 실제 임베딩 모델 → PgKnowledgeRepository → LLM Adapter)으로
띄운 앱에 `/ai/v1/questions/first`·`/next`를 보낸다. (AIS-21 DoD 1·2)

- DB는 Testcontainers pgvector의 Worker DB다. 접속 값은 배포처럼 `DB_*`와 섞어 넣는다.
- LLM은 `LLM_PROVIDER=fake`.
- 설정은 환경변수로 주입하고 `get_settings.cache_clear()`로 다시 읽게 한다.
- `asgi-lifespan`이 없으므로 `app.router.lifespan_context(app)`로 lifespan을 직접 실행한다.
"""

from collections.abc import AsyncIterator
from dataclasses import dataclass

import psycopg
import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

import app.main as app_main
from app.core.config import get_settings
from app.llm.base import LLMTimeoutError, LLMUnavailableError
from app.llm.fake import FakeLLMAdapter
from tests.contracts import assert_contract
from tests.integration.conftest import (
    COMBO_E2E,
    COMBO_EMPTY,
    SeedRow,
    delete_knowledge,
    insert_knowledge,
)

pytestmark = [pytest.mark.integration, pytest.mark.embedding]

OCC, EXP = COMBO_E2E
RESPONSE_KEYS = {"questionType", "questionText", "knowledgeId", "idealAnswerSummary"}
FIRST_SCHEMA = "ai-worker/questions-first.response.schema.json"
NEXT_SCHEMA = "ai-worker/questions-next.response.schema.json"
ERROR_SCHEMA = "ai-worker/error.response.schema.json"

QUESTIONS = [
    "연구 과제를 수행하면서 실험 설계를 어떻게 하셨나요?",
    "실험 결과가 가설과 다르게 나왔을 때 어떻게 대응하셨나요?",
    "연구 성과를 사업부에 전달할 때 어떤 방식을 쓰셨나요?",
    "새로운 기술 동향을 어떻게 학습하고 연구에 적용하시나요?",
    "공동 연구에서 역할 분담은 어떻게 하셨나요?",
    "특허나 논문을 작성한 경험을 말씀해 주세요.",
]


def _summary(question: str) -> str | None:
    """마지막 질문만 요약이 NULL이다."""
    return None if question == QUESTIONS[-1] else f"요약: {question}"


@dataclass
class E2E:
    client: AsyncClient
    llm: FakeLLMAdapter
    knowledge: dict[str, int]  # question_text → idx


@pytest_asyncio.fixture(scope="module", loop_scope="session")
async def e2e(worker_db, embedder) -> AsyncIterator[E2E]:
    delete_knowledge(worker_db.conninfo, [COMBO_E2E])
    vectors = [await embedder.embed(text) for text in QUESTIONS]
    ids = insert_knowledge(
        worker_db.conninfo,
        [
            SeedRow(OCC, EXP, text, f"모범 답안 {i}", vector, answer_summary=_summary(text))
            for i, (text, vector) in enumerate(zip(QUESTIONS, vectors, strict=True))
        ],
    )

    created: list[FakeLLMAdapter] = []
    real_factory = app_main.create_llm_adapter

    def spy_factory(settings):
        adapter = real_factory(settings)
        created.append(adapter)
        return adapter

    with pytest.MonkeyPatch.context() as mp:
        # 면접 DB 이름·계정을 넘기는 배포에서도 읽지 않는다(없는 DB·계정이라 읽으면 기동이 실패한다)
        for key, value in {
            "DB_HOST": worker_db.host,
            "DB_PORT": str(worker_db.port),
            "DB_NAME": "no_such_interview_db",
            "DB_USER": "no_such_user",
            "DB_PASSWORD": "wrong",
            "WORKER_DB_PASSWORD": worker_db.password,
        }.items():
            mp.setenv(key, value)
        mp.setenv("LLM_PROVIDER", "fake")
        # 실제 팩토리를 그대로 부르고 만든 어댑터만 붙잡는다 (fail_next 주입용)
        mp.setattr(app_main, "create_llm_adapter", spy_factory)
        get_settings.cache_clear()
        try:
            application = app_main.create_app()
            async with (
                application.router.lifespan_context(application),
                AsyncClient(
                    transport=ASGITransport(app=application), base_url="http://test"
                ) as client,
            ):
                assert len(created) == 1
                assert isinstance(created[0], FakeLLMAdapter)
                yield E2E(client, created[0], dict(zip(QUESTIONS, ids, strict=True)))
        finally:
            get_settings.cache_clear()
            delete_knowledge(worker_db.conninfo, [COMBO_E2E])


def _first_body(occupation=OCC, experience=EXP, previous: list[str] | None = None) -> dict:
    return {
        "occupation": occupation.value,
        "experience": experience.value,
        "previousQuestions": previous or [],
    }


def _next_body(
    history: list[dict],
    next_step: int,
    max_questions: int = 5,
    previous: list[str] | None = None,
) -> dict:
    return {
        "sessionId": 900001,
        "occupation": OCC.value,
        "experience": EXP.value,
        "nextStep": next_step,
        "maxQuestions": max_questions,
        "qaHistory": history,
        "previousQuestions": previous or [],
    }


def _turn(step: int, qtype: str, question: str, answer: str) -> dict:
    return {"step": step, "questionType": qtype, "questionText": question, "answerText": answer}


async def test_first_returns_seeded_main_question(e2e: E2E) -> None:
    response = await e2e.client.post("/ai/v1/questions/first", json=_first_body())
    assert response.status_code == 200
    data = response.json()
    assert_contract(FIRST_SCHEMA, data)
    assert set(data) == RESPONSE_KEYS
    assert data["questionType"] == "MAIN"
    assert data["questionText"] in e2e.knowledge
    assert data["knowledgeId"] == e2e.knowledge[data["questionText"]]
    assert data["idealAnswerSummary"] == _summary(data["questionText"])


async def test_first_returns_503_when_combo_has_no_knowledge(e2e: E2E) -> None:
    response = await e2e.client.post("/ai/v1/questions/first", json=_first_body(*COMBO_EMPTY))
    assert response.status_code == 503
    assert response.json()["code"] == "KNOWLEDGE_NOT_FOUND"
    assert_contract(ERROR_SCHEMA, response.json())


async def test_next_after_main_returns_follow_up_with_main_knowledge_id(e2e: E2E) -> None:
    """DoD 1: 실제 pgvector 근거 + LLM 어댑터로 구조화된 꼬리질문 JSON."""
    main_question = QUESTIONS[1]
    body = _next_body(
        [_turn(1, "MAIN", main_question, "가설을 다시 세우고 대조군을 늘려 재실험했습니다.")],
        next_step=2,
    )
    response = await e2e.client.post("/ai/v1/questions/next", json=body)
    assert response.status_code == 200
    data = response.json()
    assert_contract(NEXT_SCHEMA, data)
    assert set(data) == RESPONSE_KEYS
    assert data["questionType"] == "FOLLOW_UP"
    assert data["knowledgeId"] == e2e.knowledge[main_question]
    assert data["idealAnswerSummary"] == _summary(main_question)
    assert isinstance(data["questionText"], str) and data["questionText"]
    assert data["questionText"] not in e2e.knowledge
    # 어댑터에는 근거 지식의 모범 답안이 실제 DB에서 조회돼 넘어갔다
    assert e2e.llm.follow_up_requests[-1].ideal_answer == "모범 답안 1"


async def test_follow_up_knowledge_id_matches_main_when_question_text_is_duplicated(
    e2e: E2E, worker_db, embedder
) -> None:
    """AIS-40: 같은 직군·경력에 원문이 같은 행이 2개여도, /first로 나온 본질문의 knowledgeId가
    정규(작은 idx) 행이고 그 본질문에 대한 꼬리질문 knowledgeId와 같다."""
    text = "[AIS-40] 중복 원문: 연구 윤리 문제를 겪었을 때 어떻게 판단하셨나요?"
    vector = await embedder.embed(text)
    canonical, duplicate = insert_knowledge(
        worker_db.conninfo,
        [
            SeedRow(OCC, EXP, text, "정규 모범 답안", vector),
            SeedRow(OCC, EXP, text, "중복", vector),
        ],
    )
    assert duplicate > canonical
    try:
        seen_ids: set[int] = set()
        for _ in range(80):
            response = await e2e.client.post("/ai/v1/questions/first", json=_first_body())
            assert response.status_code == 200
            data = response.json()
            if data["questionText"] == text:
                seen_ids.add(data["knowledgeId"])
        assert seen_ids == {canonical}  # 중복 원문이 한 번은 출제됐고 항상 정규 행

        body = _next_body([_turn(1, "MAIN", text, "원칙에 따라 보고했습니다.")], next_step=2)
        response = await e2e.client.post("/ai/v1/questions/next", json=body)
        assert response.status_code == 200
        follow_up = response.json()
        assert follow_up["questionType"] == "FOLLOW_UP"
        assert follow_up["knowledgeId"] == canonical
    finally:
        with psycopg.connect(worker_db.conninfo, autocommit=True) as conn:
            conn.execute(
                "DELETE FROM interview_knowledge WHERE idx = ANY(%s)", ([canonical, duplicate],)
            )


async def test_next_follow_up_for_question_not_in_knowledge_has_null_id(e2e: E2E) -> None:
    body = _next_body(
        [_turn(1, "MAIN", "지식 베이스에 없는 본질문입니다.", "답변했습니다.")], next_step=2
    )
    response = await e2e.client.post("/ai/v1/questions/next", json=body)
    assert response.status_code == 200
    data = response.json()
    assert_contract(NEXT_SCHEMA, data)
    assert data["questionType"] == "FOLLOW_UP"
    assert "knowledgeId" in data and data["knowledgeId"] is None
    assert data["idealAnswerSummary"] is None


async def test_next_after_follow_up_returns_unused_main(e2e: E2E) -> None:
    """DoD 2: 마지막이 FOLLOW_UP이면 MAIN. 이미 낸 질문은 다시 내지 않는다."""
    history = [
        _turn(1, "MAIN", QUESTIONS[0], "대조군과 실험군을 나눠 변수를 통제했습니다."),
        _turn(2, "FOLLOW_UP", "변수 통제에서 가장 어려웠던 점은?", "측정 오차였습니다."),
        _turn(3, "MAIN", QUESTIONS[2], "보고서와 데모로 설명했습니다."),
        _turn(4, "FOLLOW_UP", "데모에서 받은 반응은 어땠나요?", "긍정적이었습니다."),
    ]
    used = {QUESTIONS[0], QUESTIONS[2]}
    for _ in range(5):  # 후보 중 무작위 선택이라 여러 번 확인한다
        response = await e2e.client.post(
            "/ai/v1/questions/next", json=_next_body(history, next_step=5)
        )
        assert response.status_code == 200
        data = response.json()
        assert_contract(NEXT_SCHEMA, data)
        assert set(data) == RESPONSE_KEYS
        assert data["questionType"] == "MAIN"
        assert data["questionText"] not in used
        assert data["knowledgeId"] == e2e.knowledge[data["questionText"]]
        assert data["idealAnswerSummary"] == _summary(data["questionText"])


async def test_next_with_empty_answer_returns_unused_main(e2e: E2E) -> None:
    body = _next_body([_turn(1, "MAIN", QUESTIONS[3], "")], next_step=2)
    response = await e2e.client.post("/ai/v1/questions/next", json=body)
    assert response.status_code == 200
    data = response.json()
    assert data["questionType"] == "MAIN"
    assert data["questionText"] != QUESTIONS[3]
    assert data["knowledgeId"] == e2e.knowledge[data["questionText"]]
    assert data["idealAnswerSummary"] == _summary(data["questionText"])


@pytest.mark.parametrize("error", [LLMTimeoutError("t"), LLMUnavailableError("u")])
async def test_next_llm_failure_falls_back_to_main_200(e2e: E2E, error: Exception) -> None:
    e2e.llm.fail_next(error)
    body = _next_body([_turn(1, "MAIN", QUESTIONS[4], "역할을 문서로 나눴습니다.")], next_step=2)
    response = await e2e.client.post("/ai/v1/questions/next", json=body)
    assert response.status_code == 200
    data = response.json()
    assert set(data) == RESPONSE_KEYS
    assert data["questionType"] == "MAIN"
    assert data["questionText"] != QUESTIONS[4]
    assert data["knowledgeId"] == e2e.knowledge[data["questionText"]]
    assert data["idealAnswerSummary"] == _summary(data["questionText"])


async def _run_interview(e2e: E2E, previous: list[str], answer: str) -> list[str]:
    """5문항 면접을 끝까지 진행하고 본질문을 나온 순서대로 돌려준다."""
    history: list[dict] = []
    for step in range(1, 6):
        if step == 1:
            path, body = "first", _first_body(previous=previous)
        else:
            path, body = "next", _next_body(history, next_step=step, previous=previous)
        response = await e2e.client.post(f"/ai/v1/questions/{path}", json=body)
        assert response.status_code == 200
        data = response.json()
        history.append(_turn(step, data["questionType"], data["questionText"], answer))
    return [turn["questionText"] for turn in history if turn["questionType"] == "MAIN"]


async def test_next_interview_uses_only_unseen_questions(e2e: E2E) -> None:
    """AIS-83 DoD: 질문 6개, 면접당 본질문 3개. 두 번째 면접은 첫 면접과 겹치지 않는다."""
    answer = "실험 설계를 바꿔 다시 검증했습니다."
    first = await _run_interview(e2e, [], answer)
    second = await _run_interview(e2e, first[::-1], answer)
    assert sorted(first + second) == sorted(QUESTIONS)


async def test_llm_fallback_uses_only_unseen_question(e2e: E2E) -> None:
    e2e.llm.fail_next(LLMTimeoutError("t"))
    body = _next_body(
        [_turn(1, "MAIN", QUESTIONS[0], "변수를 통제했습니다.")],
        next_step=2,
        previous=QUESTIONS[1:5],
    )
    response = await e2e.client.post("/ai/v1/questions/next", json=body)
    assert response.status_code == 200
    assert response.json()["questionType"] == "MAIN"
    assert response.json()["questionText"] == QUESTIONS[5]


@pytest.mark.parametrize("answer", ["보고서와 데모로 설명했습니다.", ""])
async def test_interview_completes_after_all_questions_were_used(e2e: E2E, answer: str) -> None:
    """AIS-83 DoD: 모든 질문이 나온 뒤에도 끝까지 출제되고, 같은 면접 안에서는 겹치지 않는다."""
    for _ in range(3):  # 무작위 선택이라 여러 번 확인한다
        mains = await _run_interview(e2e, QUESTIONS, answer)
        assert len(mains) == (3 if answer else 5)
        assert len(set(mains)) == len(mains)
        # 첫 질문은 최근 절반(앞 3개)을 뺀 오래된 질문에서 나온다
        assert mains[0] in QUESTIONS[3:]


async def test_trace_id_header_is_echoed(e2e: E2E) -> None:
    trace_id = "e2e-trace-7f3a9c"
    response = await e2e.client.post(
        "/ai/v1/questions/first", json=_first_body(), headers={"X-Trace-Id": trace_id}
    )
    assert response.status_code == 200
    assert response.headers["X-Trace-Id"] == trace_id

    error = await e2e.client.post(
        "/ai/v1/questions/first",
        json=_first_body(*COMBO_EMPTY),
        headers={"X-Trace-Id": trace_id},
    )
    assert error.status_code == 503
    assert error.headers["X-Trace-Id"] == trace_id
    assert error.json()["traceId"] == trace_id

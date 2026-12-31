import json
import random
from collections.abc import Sequence
from dataclasses import replace

import httpx
import pytest

from app.core.enums import Experience, Occupation, QuestionType
from app.llm.base import LLMResponseParseError, LLMTimeoutError, LLMUnavailableError, QaTurn
from app.llm.fake import FakeLLMAdapter
from app.llm.ollama import OllamaAdapter
from app.questions.policy import (
    ANSWER_MAX_CHARS,
    decide_question_type,
    exclusion_stages,
    required_main_count,
)
from app.questions.service import KnowledgeNotFoundError, QuestionService
from app.rag.base import KnowledgeItem
from tests.fakes import FakeEmbedder, FakeRepository, make_item

OCC = Occupation.ICT
EXP = Experience.EXPERIENCED
M = QuestionType.MAIN
F = QuestionType.FOLLOW_UP


_item = make_item


def _service(
    items: Sequence[KnowledgeItem] = (),
    *,
    similar_enabled: bool = True,
    candidate_limit: int = 10,
):
    repo = FakeRepository(items or [_item(i) for i in range(1, 6)], similar_enabled)
    embedder = FakeEmbedder()
    llm = FakeLLMAdapter()
    service = QuestionService(
        repo, embedder, llm, candidate_limit=candidate_limit, rng=random.Random(0)
    )
    return service, repo, embedder, llm


def _turn(step: int, qtype: QuestionType, question: str, answer: str = "답변입니다") -> QaTurn:
    return QaTurn(step=step, question_type=qtype, question_text=question, answer_text=answer)


# --- 순수 정책 ---


def test_required_main_count() -> None:
    assert required_main_count(5) == 3
    assert required_main_count(3) == 2
    assert required_main_count(4) == 2
    assert required_main_count(1) == 1


def test_decide_main_when_history_empty() -> None:
    assert decide_question_type([], 1, 5) == M


def test_decide_main_after_follow_up() -> None:
    history = [_turn(1, M, "q1"), _turn(2, F, "q2")]
    assert decide_question_type(history, 3, 5) == M


@pytest.mark.parametrize("answer", ["", "   ", "\n"])
def test_decide_main_when_last_answer_empty(answer: str) -> None:
    assert decide_question_type([_turn(1, M, "q1", answer)], 2, 5) == M


def test_decide_main_when_follow_up_would_break_min_mains() -> None:
    # 5문항, M,M 다음 3번 문항: 꼬리를 내도 2+2=4 >= 3 → FOLLOW_UP
    assert decide_question_type([_turn(1, M, "a"), _turn(2, M, "b")], 3, 5) == F
    # 5문항, M,F,M,M 다음 5번 문항: 3+0 >= 3 → FOLLOW_UP 가능
    history = [_turn(1, M, "a"), _turn(2, F, "b"), _turn(3, M, "c"), _turn(4, M, "d")]
    assert decide_question_type(history, 5, 5) == F
    # 5문항, 본질문 2개(M,F,M)인데 마지막 5번 문항: 2+0 < 3 → MAIN
    history = [_turn(1, M, "a"), _turn(2, F, "b"), _turn(3, M, "c")]
    assert decide_question_type(history, 5, 5) == M
    # 3문항, M 다음이 마지막 3번 문항(2번 건너뜀 가정): 1+0 < 2 → MAIN
    assert decide_question_type([_turn(1, M, "a")], 3, 3) == M


@pytest.mark.parametrize(
    ("max_questions", "expected"),
    [
        (5, [M, F, M, F, M]),
        (3, [M, F, M]),
        (4, [M, F, M, F]),
        (1, [M]),
    ],
)
async def test_flow_with_all_answers(max_questions: int, expected: list[QuestionType]) -> None:
    service, *_ = _service([_item(i) for i in range(1, 10)])
    history: list[QaTurn] = []
    for step in range(1, max_questions + 1):
        result = await service.next_question(OCC, EXP, step, max_questions, history)
        history.append(_turn(step, result.question_type, result.question_text))
    assert [turn.question_type for turn in history] == expected
    assert sum(1 for t in history if t.question_type == M) >= required_main_count(max_questions)


async def test_history_is_sorted_by_step() -> None:
    service, *_ = _service()
    # 순서가 뒤섞여 들어와도 마지막(step 2)은 FOLLOW_UP → MAIN
    history = [_turn(2, F, "꼬리"), _turn(1, M, "질문 1")]
    result = await service.next_question(OCC, EXP, 3, 5, history)
    assert result.question_type == M


# --- 서비스 ---


async def test_first_question_returns_knowledge_text_and_idx() -> None:
    service, _, _, llm = _service([_item(7)])
    result = await service.first_question(OCC, EXP)
    assert (result.question_type, result.question_text, result.knowledge_id) == (M, "질문 7", 7)
    assert result.ideal_answer_summary == "요약 7"
    assert result.fallback is False
    assert llm.follow_up_requests == []


async def test_first_question_raises_when_no_knowledge() -> None:
    service, *_ = _service([_item(1, occupation=Occupation.BM)])
    with pytest.raises(KnowledgeNotFoundError):
        await service.first_question(OCC, EXP)


async def test_next_with_empty_history_behaves_like_first() -> None:
    service, _, embedder, _ = _service([_item(3)])
    result = await service.next_question(OCC, EXP, 1, 5, [])
    assert (result.question_type, result.knowledge_id) == (M, 3)
    assert embedder.texts == []


async def test_after_follow_up_returns_main_without_llm() -> None:
    service, _, _, llm = _service()
    history = [_turn(1, M, "질문 1"), _turn(2, F, "꼬리질문")]
    result = await service.next_question(OCC, EXP, 3, 5, history)
    assert result.question_type == M
    assert llm.follow_up_requests == []


async def test_follow_up_uses_previous_main_knowledge_id() -> None:
    service, repo, _, llm = _service()
    result = await service.next_question(OCC, EXP, 2, 5, [_turn(1, M, "질문 3", "제 경험은")])
    assert result.question_type == F
    assert result.knowledge_id == 3
    assert result.ideal_answer_summary == "요약 3"
    assert repo.find_calls == ["질문 3"]
    request = llm.follow_up_requests[0]
    assert request.main_question == "질문 3"
    assert request.ideal_answer == "모범 답안 3"
    assert request.answer == "제 경험은"
    assert [t.step for t in request.history] == [1]


async def test_follow_up_knowledge_id_null_without_basis() -> None:
    service, _, _, llm = _service()
    result = await service.next_question(OCC, EXP, 2, 5, [_turn(1, M, "지식에 없는 질문")])
    assert result.question_type == F
    assert result.knowledge_id is None
    assert result.ideal_answer_summary is None
    assert llm.follow_up_requests[0].ideal_answer is None


@pytest.mark.parametrize("summary", [None, "", "  앞뒤 공백\n그대로  "])
async def test_ideal_answer_summary_is_passed_through_unchanged(summary: str | None) -> None:
    """요약이 NULL이면 None, 있으면 다듬지 않은 원문. 본질문·꼬리질문·대체 본질문 모두 같다."""
    items = [replace(_item(i), answer_summary=summary) for i in (1, 2)]
    service, _, _, llm = _service(items)
    first = await service.first_question(OCC, EXP)
    follow_up = await service.next_question(OCC, EXP, 2, 5, [_turn(1, M, "질문 1")])
    llm.fail_next(LLMTimeoutError("t"))
    fallback = await service.next_question(OCC, EXP, 2, 5, [_turn(1, M, "질문 1")])
    assert [r.question_type for r in (first, follow_up, fallback)] == [M, F, M]
    assert fallback.fallback is True
    for result in (first, follow_up, fallback):
        assert result.knowledge_id is not None
        assert result.ideal_answer_summary == summary


async def test_follow_up_truncates_answer() -> None:
    service, _, _, llm = _service()
    long_answer = "가" * (ANSWER_MAX_CHARS + 500)
    await service.next_question(OCC, EXP, 2, 5, [_turn(1, M, "질문 1", long_answer)])
    request = llm.follow_up_requests[0]
    assert len(request.answer) == ANSWER_MAX_CHARS
    assert len(request.history[0].answer_text) == ANSWER_MAX_CHARS


async def test_main_selection_truncates_embedded_answer() -> None:
    service, _, embedder, _ = _service()
    long_answer = "나" * (ANSWER_MAX_CHARS + 1)
    history = [_turn(1, M, "질문 1"), _turn(2, F, "꼬리", long_answer)]
    await service.next_question(OCC, EXP, 3, 5, history)
    assert embedder.texts == ["나" * ANSWER_MAX_CHARS]


@pytest.mark.parametrize(
    "error",
    [LLMTimeoutError("t"), LLMUnavailableError("u"), LLMResponseParseError("p")],
)
async def test_llm_failure_falls_back_to_main(error: Exception) -> None:
    service, _, _, llm = _service()
    llm.fail_next(error)
    result = await service.next_question(OCC, EXP, 2, 5, [_turn(1, M, "질문 1")])
    assert result.question_type == M
    assert result.fallback is True
    assert result.question_text != "질문 1"
    assert result.knowledge_id is not None
    assert result.ideal_answer_summary == f"요약 {result.knowledge_id}"


async def test_main_excludes_previous_questions_and_uses_similarity() -> None:
    service, repo, embedder, _ = _service(candidate_limit=3)
    history = [_turn(1, M, "질문 1"), _turn(2, F, "꼬리", "답변")]
    result = await service.next_question(OCC, EXP, 3, 5, history)
    assert result.question_text not in {"질문 1", "꼬리"}
    assert repo.search_calls[0]["exclude"] == ["질문 1", "꼬리"]
    assert repo.search_calls[0]["limit"] == 3
    assert embedder.texts == ["답변"]
    assert repo.pick_calls == []


async def test_empty_answer_skips_embedding_and_picks_random() -> None:
    service, repo, embedder, llm = _service()
    result = await service.next_question(OCC, EXP, 2, 5, [_turn(1, M, "질문 1", "")])
    assert result.question_type == M
    assert result.question_text != "질문 1"
    assert embedder.texts == []
    assert repo.search_calls == []
    assert repo.pick_calls == [["질문 1"]]
    assert llm.follow_up_requests == []


async def test_falls_back_to_random_when_similarity_empty() -> None:
    service, repo, _, _ = _service(similar_enabled=False)
    history = [_turn(1, M, "질문 1"), _turn(2, F, "꼬리")]
    result = await service.next_question(OCC, EXP, 3, 5, history)
    assert result.question_type == M
    assert repo.pick_calls == [["질문 1", "꼬리"]]


async def test_raises_when_all_questions_used() -> None:
    service, *_ = _service([_item(1)])
    history = [_turn(1, M, "질문 1"), _turn(2, F, "꼬리")]
    with pytest.raises(KnowledgeNotFoundError):
        await service.next_question(OCC, EXP, 3, 5, history)


async def test_llm_fallback_raises_when_no_knowledge_left() -> None:
    service, _, _, llm = _service([_item(1)])
    llm.fail_next(LLMTimeoutError("t"))
    with pytest.raises(KnowledgeNotFoundError):
        await service.next_question(OCC, EXP, 2, 5, [_turn(1, M, "질문 1")])


# --- 지난 면접 질문 제외 (AIS-83) ---


@pytest.mark.parametrize(
    ("asked", "previous", "expected"),
    [
        (["a"], [], [["a"]]),
        ([], ["p1"], [["p1"], []]),  # 1개면 절반(올림)도 1개라 2단계가 1단계와 같다
        (["a"], ["p1", "p2"], [["a", "p1", "p2"], ["a", "p1"], ["a"]]),
        ([], ["p1", "p2", "p3"], [["p1", "p2", "p3"], ["p1", "p2"], []]),  # 홀수면 올림
        (["a", "p1"], ["p1", "p2"], [["a", "p1", "p2"], ["a", "p1"]]),  # 겹쳐도 중복 없음
    ],
)
def test_exclusion_stages(asked, previous, expected) -> None:
    assert exclusion_stages(asked, previous) == expected


@pytest.mark.parametrize(
    ("previous", "expected", "pick_calls"),
    [
        (["질문 1"], "질문 2", 1),  # 1단계: 안 나온 질문
        (["질문 1", "질문 2", "질문 3"], "질문 3", 2),  # 2단계: 최근 2개만 제외
    ],
)
async def test_first_question_excludes_previous(previous, expected, pick_calls) -> None:
    service, repo, embedder, _ = _service([_item(i) for i in range(1, 4)])
    result = await service.first_question(OCC, EXP, previous)
    assert result.question_text == expected
    assert len(repo.pick_calls) == pick_calls
    assert embedder.texts == []


async def test_first_question_drops_all_previous_when_nothing_left() -> None:
    service, repo, _, _ = _service([_item(1)])
    result = await service.first_question(OCC, EXP, ["질문 1", "지금은 없는 질문"])
    assert result.question_text == "질문 1"
    assert repo.pick_calls[-1] == []


@pytest.mark.parametrize("answer", ["답변", ""])
@pytest.mark.parametrize(
    ("previous", "allowed", "stage_count"),
    [
        (["질문 2", "질문 3"], {"질문 4"}, 1),
        (["질문 4", "질문 2", "질문 3"], {"질문 3"}, 2),
        # 최근 절반이 남은 질문을 모두 덮으면 같은 면접 질문만 제외한다
        (["질문 2", "질문 3", "질문 4", "x", "y"], {"질문 2", "질문 3", "질문 4"}, 3),
    ],
)
async def test_main_question_stages(previous, allowed, stage_count, answer) -> None:
    service, repo, embedder, _ = _service([_item(i) for i in range(1, 5)])
    history = [_turn(1, M, "질문 1"), _turn(2, F, "꼬리", answer)]
    result = await service.next_question(OCC, EXP, 3, 5, history, previous)
    assert result.question_text in allowed
    if answer:  # 모든 단계에서 유사도 선택을 유지하고 임베딩은 한 번만 한다
        assert len(repo.search_calls) == stage_count
        assert embedder.texts == [answer]
    else:
        assert len(repo.pick_calls) == stage_count
        assert embedder.texts == []


async def test_same_interview_question_is_never_repeated() -> None:
    """모든 단계를 풀어도 같은 면접 질문밖에 없으면 KNOWLEDGE_NOT_FOUND."""
    service, *_ = _service([_item(1)])
    history = [_turn(1, M, "질문 1"), _turn(2, F, "꼬리")]
    with pytest.raises(KnowledgeNotFoundError):
        await service.next_question(OCC, EXP, 3, 5, history, ["질문 1", "질문 2"])


async def test_follow_up_ignores_previous_questions() -> None:
    service, repo, _, _ = _service()
    result = await service.next_question(OCC, EXP, 2, 5, [_turn(1, M, "질문 3")], ["질문 3"])
    assert (result.question_type, result.knowledge_id) == (F, 3)
    assert repo.find_calls == ["질문 3"]


def _ollama_returning(content: str) -> OllamaAdapter:
    """실제 OllamaAdapter(파싱·검증 포함)에 MockTransport로 고정 응답을 주입한다."""

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"message": {"role": "assistant", "content": content}})

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return OllamaAdapter("http://ollama.test", "test-model", 2.0, client=client)


@pytest.mark.parametrize("blank", ["     ", "\n\t  \n", ""])
async def test_blank_follow_up_from_llm_falls_back_to_main(blank: str) -> None:
    """LLM이 공백뿐인 꼬리질문을 내면 검증 실패 → 본질문으로 대체한다."""
    llm = _ollama_returning(json.dumps({"question_text": blank}))
    repo = FakeRepository([_item(i) for i in range(1, 6)])
    service = QuestionService(repo, FakeEmbedder(), llm, rng=random.Random(0))
    result = await service.next_question(OCC, EXP, 2, 5, [_turn(1, M, "질문 1")])
    await llm.aclose()
    assert result.question_type == M
    assert result.fallback is True
    assert result.question_text != "질문 1"
    assert result.question_text.strip()


async def test_follow_up_with_surrounding_whitespace_is_stripped() -> None:
    llm = _ollama_returning(
        json.dumps({"question_text": "  그때 가장 어려웠던 점은 무엇인가요?\n"})
    )
    repo = FakeRepository([_item(i) for i in range(1, 6)])
    service = QuestionService(repo, FakeEmbedder(), llm, rng=random.Random(0))
    result = await service.next_question(OCC, EXP, 2, 5, [_turn(1, M, "질문 1")])
    assert result.question_type == F
    assert result.fallback is False
    assert result.question_text == "그때 가장 어려웠던 점은 무엇인가요?"
    assert result.knowledge_id == 1

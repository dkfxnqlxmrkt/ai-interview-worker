"""AIS-51 대체 본질문 추측 실행: 꼬리질문 LLM 호출과 동시에 대체용 본질문 후보 조회를 시작한다.

- 대체(LLMError) 시 미리 조회한 후보를 쓰고, 결과는 기존 대체 경로(`_select_main`)와 같다.
- 꼬리질문이 성공하면 미리 시작한 Task를 취소·정리한다.
- MAIN이 정해진 경로는 추측 실행을 하지 않는다.
"""

import asyncio
import gc
import logging
import random
import time

import pytest

from app.core.enums import Experience, Occupation, QuestionType
from app.llm.base import (
    LLMResponseParseError,
    LLMTimeoutError,
    LLMUnavailableError,
    QaTurn,
)
from app.llm.fake import FakeLLMAdapter
from app.questions.service import KnowledgeNotFoundError, QuestionService
from tests.fakes import FakeEmbedder, FakeRepository, make_item
from tests.unit.test_api_questions import _make_app, _next_body, _post

OCC = Occupation.ICT
EXP = Experience.EXPERIENCED
M = QuestionType.MAIN
F = QuestionType.FOLLOW_UP

HISTORY = [QaTurn(step=1, question_type=M, question_text="질문 1", answer_text="제 경험은")]


class SlowLLM(FakeLLMAdapter):
    """꼬리질문이 `delay`초 걸린 뒤 성공하거나 `error`를 던진다(실시간)."""

    def __init__(self, delay: float = 0.0, error: Exception | None = None) -> None:
        super().__init__()
        self.delay = delay
        self.error = error

    async def generate_follow_up(self, request):
        await asyncio.sleep(self.delay)
        if self.error is not None:
            raise self.error
        return await super().generate_follow_up(request)


class SlowEmbedder(FakeEmbedder):
    """임베딩이 `delay`초 걸린다(Ollama가 CPU를 점유할 때). 취소되면 기록한다."""

    def __init__(self, delay: float) -> None:
        super().__init__()
        self.delay = delay
        self.cancelled = False

    async def embed(self, text):
        try:
            await asyncio.sleep(self.delay)
        except asyncio.CancelledError:
            self.cancelled = True
            raise
        return await super().embed(text)


class ConnectionTrackingRepository(FakeRepository):
    """search_similar가 커넥션을 잡은 채 `hold`초 걸린다. 반환 여부를 센다(풀 반환 흉내)."""

    def __init__(self, items, hold: float = 0.0, error: Exception | None = None) -> None:
        super().__init__(items)
        self.hold = hold
        self.error = error
        self.in_use = 0
        self.cancelled = False

    async def search_similar(self, *args, **kwargs):
        self.in_use += 1  # pool.connection() 진입
        try:
            await asyncio.sleep(self.hold)
            if self.error is not None:
                raise self.error
            return await super().search_similar(*args, **kwargs)
        except asyncio.CancelledError:
            self.cancelled = True
            raise
        finally:
            self.in_use -= 1  # pool.connection() 종료 → 풀 반환


class TaskRecordingService(QuestionService):
    """후보 조회가 요청 Task 밖(추측 실행 Task)에서 돌았는지 기록한다."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.fetch_tasks: list[asyncio.Task | None] = []

    async def _fetch_main_candidates(self, *args, **kwargs):
        self.fetch_tasks.append(asyncio.current_task())
        return await super()._fetch_main_candidates(*args, **kwargs)


def _items():
    return [make_item(i) for i in range(1, 6)]


def _service(llm, *, embedder=None, repo=None, cls=QuestionService, seed=0):
    return cls(
        repo or FakeRepository(_items()),
        embedder or FakeEmbedder(),
        llm,
        rng=random.Random(seed),
    )


@pytest.mark.parametrize(
    "error", [LLMTimeoutError("t"), LLMUnavailableError("u"), LLMResponseParseError("p")]
)
async def test_fallback_uses_prefetched_main_identical_to_legacy_fallback(error):
    for seed in range(5):
        embedder = FakeEmbedder()
        repo = FakeRepository(_items())
        service = _service(SlowLLM(error=error), embedder=embedder, repo=repo, seed=seed)
        result = await service.next_question(OCC, EXP, 2, 5, HISTORY)

        # 기존 대체 경로: 같은 rng 시드로 LLM 실패 뒤 _select_main을 부른 결과
        legacy = await _service(FakeLLMAdapter(), seed=seed)._select_main(
            OCC, EXP, list(HISTORY), ()
        )
        assert (result.question_type, result.question_text, result.knowledge_id) == (
            legacy.question_type,
            legacy.question_text,
            legacy.knowledge_id,
        )
        assert result.fallback is True
        assert isinstance(result.fallback_prefetch_ready, bool)
        assert result.fallback_wait_ms is not None
        # 후보 조회는 한 번만(추측 실행), 출제 이력 제외 규칙도 같다
        assert embedder.texts == ["제 경험은"]
        assert [call["exclude"] for call in repo.search_calls] == [["질문 1"]]


async def test_fallback_to_random_when_no_similar_candidates_matches_legacy():
    repo = FakeRepository(_items(), similar_enabled=False)
    service = _service(SlowLLM(error=LLMTimeoutError("t")), repo=repo)
    result = await service.next_question(OCC, EXP, 2, 5, HISTORY)
    assert result.fallback is True
    assert result.question_text == "질문 2"  # pick_random(질문 1 제외)의 첫 행
    assert result.knowledge_id == 2
    assert repo.pick_calls == [["질문 1"]]


@pytest.mark.parametrize(
    ("previous", "expected_excludes", "expected"),
    [
        # 1단계: 지난 질문을 모두 빼도 질문 5가 남는다
        (["질문 2", "질문 3", "질문 4"], [["질문 1", "질문 2", "질문 3", "질문 4"]], {"질문 5"}),
        # 2단계: 최근 절반(2·3)만 빼고 다시 고른다
        (
            ["질문 2", "질문 3", "질문 4", "질문 5"],
            [["질문 1", "질문 2", "질문 3", "질문 4", "질문 5"], ["질문 1", "질문 2", "질문 3"]],
            {"질문 4", "질문 5"},
        ),
    ],
)
async def test_fallback_excludes_previous_questions(previous, expected_excludes, expected):
    embedder = FakeEmbedder()
    repo = FakeRepository(_items())
    service = _service(SlowLLM(error=LLMTimeoutError("t")), embedder=embedder, repo=repo)
    result = await service.next_question(OCC, EXP, 2, 5, HISTORY, previous)
    assert result.fallback is True
    assert result.question_text in expected
    assert [call["exclude"] for call in repo.search_calls] == expected_excludes
    assert embedder.texts == ["제 경험은"]  # 단계가 늘어도 임베딩은 한 번


async def test_follow_up_success_cancels_prefetch_and_returns_connection():
    before = asyncio.all_tasks()
    repo = ConnectionTrackingRepository(_items(), hold=5.0)  # 조회가 커넥션을 잡고 있다
    service = _service(SlowLLM(delay=0.05), repo=repo)

    result = await service.next_question(OCC, EXP, 2, 5, HISTORY)

    assert result.question_type == F
    assert result.fallback is False
    assert repo.cancelled is True  # 추측 실행이 취소됐다
    assert repo.in_use == 0  # 커넥션이 반환됐다
    assert [t for t in asyncio.all_tasks() - before if not t.done()] == []


async def test_follow_up_success_cancels_prefetch_during_embedding():
    embedder = SlowEmbedder(delay=5.0)
    service = _service(SlowLLM(delay=0.05), embedder=embedder)
    result = await service.next_question(OCC, EXP, 2, 5, HISTORY)
    assert result.question_type == F
    assert embedder.cancelled is True


async def test_slow_embedding_overlaps_llm_timeout():
    """임베딩 지연(Ollama CPU 점유)이 꼬리질문 타임아웃과 겹친다. 응답 ≈ 타임아웃 + α.

    실측 비율(타임아웃 11s, 임베딩 2s)을 실시간 1/20로 줄였다: 타임아웃 0.55s, 임베딩 0.1s.
    """
    llm_timeout, embed_delay = 0.55, 0.1

    service = _service(
        SlowLLM(delay=llm_timeout, error=LLMTimeoutError("t")),
        embedder=SlowEmbedder(embed_delay),
    )
    started = time.perf_counter()
    result = await service.next_question(OCC, EXP, 2, 5, HISTORY)
    elapsed = time.perf_counter() - started
    assert result.fallback is True

    # 이전 방식: 타임아웃 뒤에 대체를 시작(타임아웃 + 임베딩)
    legacy_started = time.perf_counter()
    await asyncio.sleep(llm_timeout)
    await _service(FakeLLMAdapter(), embedder=SlowEmbedder(embed_delay))._select_main(
        OCC, EXP, list(HISTORY), ()
    )
    legacy_elapsed = time.perf_counter() - legacy_started

    assert elapsed < llm_timeout + embed_delay / 2  # 대체가 타임아웃 시점에 이미 끝나 있다
    assert elapsed < legacy_elapsed
    assert result.fallback_wait_ms is not None and result.fallback_wait_ms < embed_delay * 1000 / 2


async def test_embedding_slower_than_llm_waits_only_the_remainder():
    service = _service(SlowLLM(delay=0.1, error=LLMTimeoutError("t")), embedder=SlowEmbedder(0.3))
    started = time.perf_counter()
    result = await service.next_question(OCC, EXP, 2, 5, HISTORY)
    elapsed = time.perf_counter() - started
    assert result.fallback is True
    assert elapsed < 0.3 + 0.1  # 직렬(0.4s)이 아니라 둘 중 긴 쪽만큼
    assert result.fallback_wait_ms >= 100  # LLM 실패 뒤 남은 임베딩 시간을 기다렸다


@pytest.mark.parametrize(
    "history",
    [
        # 직전이 FOLLOW_UP → 반드시 MAIN
        [
            QaTurn(step=1, question_type=M, question_text="질문 1", answer_text="답변"),
            QaTurn(step=2, question_type=F, question_text="꼬리", answer_text="답변"),
        ],
        # 무응답 → MAIN
        [QaTurn(step=1, question_type=M, question_text="질문 1", answer_text="")],
    ],
)
async def test_forced_main_path_does_not_prefetch(history):
    llm = FakeLLMAdapter()
    service = _service(llm, cls=TaskRecordingService)
    current = asyncio.current_task()
    result = await service.next_question(OCC, EXP, len(history) + 1, 5, history)
    assert result.question_type == M
    assert result.fallback is False
    assert llm.follow_up_requests == []
    # 후보 조회는 요청 Task 안에서 한 번만(추측 실행 Task 없음)
    assert service.fetch_tasks == [current]


async def test_follow_up_path_prefetches_in_separate_task():
    service = _service(FakeLLMAdapter(), cls=TaskRecordingService)
    current = asyncio.current_task()
    result = await service.next_question(OCC, EXP, 2, 5, HISTORY)
    assert result.question_type == F
    # fake provider: LLM이 즉시 끝나 추측 실행 Task는 시작 전에 취소된다(호출 기록 없음)
    assert all(task is not current for task in service.fetch_tasks)


async def test_prefetch_failure_is_raised_on_fallback_like_legacy():
    repo = ConnectionTrackingRepository(_items(), error=RuntimeError("db down"))
    service = _service(SlowLLM(error=LLMTimeoutError("t")), repo=repo)
    with pytest.raises(RuntimeError, match="db down"):
        await service.next_question(OCC, EXP, 2, 5, HISTORY)
    assert repo.in_use == 0


async def test_prefetch_no_knowledge_left_raises_like_legacy():
    service = _service(SlowLLM(error=LLMTimeoutError("t")), repo=FakeRepository([make_item(1)]))
    with pytest.raises(KnowledgeNotFoundError):
        await service.next_question(OCC, EXP, 2, 5, HISTORY)


async def test_failed_prefetch_after_follow_up_success_leaves_no_unretrieved_exception():
    loop = asyncio.get_running_loop()
    reported: list[dict] = []
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: reported.append(context))
    try:
        repo = ConnectionTrackingRepository(_items(), error=RuntimeError("db down"))
        service = _service(SlowLLM(delay=0.05), repo=repo)  # 조회가 먼저 실패하고 LLM은 성공
        result = await service.next_question(OCC, EXP, 2, 5, HISTORY)
        assert result.question_type == F
        gc.collect()
        await asyncio.sleep(0)
    finally:
        loop.set_exception_handler(previous)
    assert reported == []


async def test_outer_cancel_cleans_up_prefetch():
    before = asyncio.all_tasks()
    repo = ConnectionTrackingRepository(_items(), hold=5.0)
    service = _service(SlowLLM(delay=5.0), repo=repo)
    task = asyncio.create_task(service.next_question(OCC, EXP, 2, 5, HISTORY))
    await asyncio.sleep(0.05)
    task.cancel()  # 요청 데드라인
    with pytest.raises(asyncio.CancelledError):
        await task
    assert repo.in_use == 0
    assert [t for t in asyncio.all_tasks() - before if not t.done()] == []


async def test_router_logs_fallback_prefetch_ready(caplog):
    llm = FakeLLMAdapter()
    llm.fail_next(LLMTimeoutError("t"))
    service = QuestionService(FakeRepository(_items()), FakeEmbedder(), llm, rng=random.Random(0))
    body = _next_body(
        [{"step": 1, "questionType": "MAIN", "questionText": "질문 1", "answerText": "a"}]
    )
    with caplog.at_level(logging.INFO):
        response = await _post(_make_app(service), "/ai/v1/questions/next", body)
    assert response.status_code == 200
    (record,) = [r for r in caplog.records if r.getMessage() == "next question selected"]
    assert record.fallback is True
    assert isinstance(record.fallbackPrefetchReady, bool)
    assert isinstance(record.fallbackWaitMs, int)
    assert isinstance(record.elapsedMs, int)


async def test_router_log_has_no_prefetch_fields_without_fallback(caplog):
    service = QuestionService(
        FakeRepository(_items()), FakeEmbedder(), FakeLLMAdapter(), rng=random.Random(0)
    )
    body = _next_body(
        [{"step": 1, "questionType": "MAIN", "questionText": "질문 1", "answerText": "a"}]
    )
    with caplog.at_level(logging.INFO):
        await _post(_make_app(service), "/ai/v1/questions/next", body)
    (record,) = [r for r in caplog.records if r.getMessage() == "next question selected"]
    assert record.fallback is False
    assert not hasattr(record, "fallbackPrefetchReady")


def test_deadline_plus_prefetch_cleanup_stays_under_core_api_timeout():
    """데드라인 취소 시 정리 대기만큼 503이 늦어져도 Core API 응답 타임아웃(15초) 안이다."""
    from app.core.config import Settings
    from app.questions.service import PREFETCH_CLEANUP_SECONDS

    assert Settings().request_deadline_seconds + PREFETCH_CLEANUP_SECONDS < 15

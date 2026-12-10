"""SentenceTransformerEmbedder: 실제 모델 없이 인코딩 호출·차원 검증만 본다."""

import numpy as np
import pytest

from app.rag import embedder as embedder_module
from app.rag.base import EMBEDDING_DIMENSION
from app.rag.embedder import EmbeddingDimensionError, SentenceTransformerEmbedder


class FakeModel:
    def __init__(self, dim: int, out_dim: int | None = None) -> None:
        self._dim = dim
        self._out_dim = out_dim if out_dim is not None else dim
        self.kwargs: dict[str, object] = {}

    def get_embedding_dimension(self) -> int:
        return self._dim

    def encode(self, text: str, **kwargs: object) -> np.ndarray:
        self.kwargs = kwargs
        vec = np.ones(self._out_dim, dtype=np.float32)
        return vec / np.linalg.norm(vec)


def _patch_model(monkeypatch: pytest.MonkeyPatch, model: FakeModel) -> dict[str, object]:
    captured: dict[str, object] = {}

    def factory(name: str, device: str) -> FakeModel:
        captured.update(name=name, device=device)
        return model

    monkeypatch.setattr(embedder_module, "SentenceTransformer", factory)
    return captured


async def test_embed_returns_normalized_list_on_cpu(monkeypatch: pytest.MonkeyPatch) -> None:
    model = FakeModel(EMBEDDING_DIMENSION)
    captured = _patch_model(monkeypatch, model)
    emb = SentenceTransformerEmbedder("jhgan/ko-sroberta-multitask")
    vector = await emb.embed("질문")
    assert captured["device"] == "cpu"
    assert model.kwargs["normalize_embeddings"] is True
    assert isinstance(vector, list) and len(vector) == EMBEDDING_DIMENSION
    assert all(isinstance(v, float) for v in vector)


def test_wrong_model_dimension_fails_at_load(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_model(monkeypatch, FakeModel(384))
    with pytest.raises(EmbeddingDimensionError):
        SentenceTransformerEmbedder("other-model")


async def test_wrong_output_shape_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_model(monkeypatch, FakeModel(EMBEDDING_DIMENSION, out_dim=10))
    emb = SentenceTransformerEmbedder("m")
    with pytest.raises(EmbeddingDimensionError):
        await emb.embed("질문")

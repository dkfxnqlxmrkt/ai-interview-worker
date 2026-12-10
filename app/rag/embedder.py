"""질의 임베딩. interview_knowledge 적재(data-pipeline)와 같은 모델·정규화를 쓴다."""

import asyncio

import numpy as np
from sentence_transformers import SentenceTransformer

from app.rag.base import EMBEDDING_DIMENSION


class EmbeddingDimensionError(RuntimeError):
    """모델 출력 차원이 interview_knowledge.embedding(vector(768))과 다르다."""


class SentenceTransformerEmbedder:
    """`Embedder` 구현.

    생성자에서 모델을 로드하므로 무겁다. 앱 시작(lifespan)에서 한 번만
    `await asyncio.to_thread(SentenceTransformerEmbedder, name)`으로 만든다.
    """

    def __init__(self, model_name: str) -> None:
        self._model = SentenceTransformer(model_name, device="cpu")
        # sentence-transformers 6에서 get_sentence_embedding_dimension이 이름을 바꿨다
        get_dim = getattr(self._model, "get_embedding_dimension", None) or (
            self._model.get_sentence_embedding_dimension
        )
        dim = get_dim()
        if dim is not None and dim != EMBEDDING_DIMENSION:
            raise EmbeddingDimensionError(
                f"model {model_name} dimension {dim} != {EMBEDDING_DIMENSION}"
            )

    def _encode(self, text: str) -> list[float]:
        vector = self._model.encode(
            text,
            normalize_embeddings=True,
            convert_to_numpy=True,
            show_progress_bar=False,
        )
        array = np.asarray(vector, dtype=np.float32)
        if array.shape != (EMBEDDING_DIMENSION,):
            raise EmbeddingDimensionError(
                f"embedding shape {array.shape} != ({EMBEDDING_DIMENSION},)"
            )
        return array.tolist()

    async def embed(self, text: str) -> list[float]:
        return await asyncio.to_thread(self._encode, text)

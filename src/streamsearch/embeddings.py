import re
import threading
import zlib
from collections import OrderedDict

import numpy as np


class HashEmbedder:
    """Offline, deterministic bag-of-words embedder. For tests and machines without the model."""

    dim = 128

    def embed(self, texts: list[str]) -> list[list[float]]:
        out = []
        for text in texts:
            vec = np.zeros(self.dim, dtype=np.float32)
            for token in re.findall(r"\w+", text.lower()):
                vec[zlib.crc32(token.encode()) % self.dim] += 1.0
            norm = np.linalg.norm(vec)
            out.append((vec / norm if norm else vec).tolist())
        return out


class SentenceTransformerEmbedder:
    def __init__(self, name: str = "sentence-transformers/all-MiniLM-L6-v2"):
        self._name = name
        self._model = None

    def embed(self, texts: list[str]) -> list[list[float]]:
        if self._model is None:
            from sentence_transformers import SentenceTransformer

            self._model = SentenceTransformer(self._name)
        return self._model.encode(texts, batch_size=64, normalize_embeddings=True).tolist()


def build_embedder(name: str):
    return HashEmbedder() if name == "hash" else SentenceTransformerEmbedder()


class CachedQueryEmbedder:
    """LRU over single-text embeds (search queries). Batches pass straight through."""

    def __init__(self, inner, size: int = 2048):
        self.inner, self.size = inner, size
        self._cache: OrderedDict[str, list[float]] = OrderedDict()
        self._lock = threading.Lock()

    def embed(self, texts: list[str]) -> list[list[float]]:
        if len(texts) != 1:
            return self.inner.embed(texts)
        with self._lock:
            if texts[0] in self._cache:
                self._cache.move_to_end(texts[0])
                return [self._cache[texts[0]]]
        vector = self.inner.embed(texts)[0]
        with self._lock:
            self._cache[texts[0]] = vector
            while len(self._cache) > self.size:
                self._cache.popitem(last=False)
        return [vector]

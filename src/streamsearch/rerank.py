import re


class CrossEncoderReranker:
    def __init__(self, name: str = "cross-encoder/ms-marco-MiniLM-L-6-v2"):
        self._name = name
        self._model = None

    def score(self, query: str, texts: list[str]) -> list[float]:
        if self._model is None:
            from sentence_transformers import CrossEncoder

            self._model = CrossEncoder(self._name)
        return self._model.predict([(query, t) for t in texts], batch_size=32).tolist()


class OverlapReranker:
    """Offline stand-in: fraction of query terms present in the text."""

    def score(self, query: str, texts: list[str]) -> list[float]:
        terms = set(re.findall(r"\w+", query.lower()))
        return [len(terms & set(re.findall(r"\w+", t.lower()))) / max(len(terms), 1) for t in texts]


def build_reranker(name: str):
    return OverlapReranker() if name == "overlap" else CrossEncoderReranker()

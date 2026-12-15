"""Hybrid retrieval: BM25 + vectors -> RRF -> optional cross-encoder rerank -> optional recency blend.

Scoring contract: each result's `score` is in [0, 1] and only comparable inside one response.
  relevance = rerank score (min-max normalised over the pool) if reranking ran, else RRF / max RRF
  recency   = 0.5 ** (age_days / half_life_days)
  score     = (1 - recency_weight) * relevance + recency_weight * recency
`signals` carries the raw RRF, rerank and recency values for debugging and evaluation.
"""
import threading
from datetime import datetime, timezone

from streamsearch import config
from streamsearch.fusion import rrf
from streamsearch.retrieval import keyword_search, load_documents, semantic_search
from streamsearch.schemas import SearchFilters
from streamsearch.telemetry import stage

# The cross-encoder is CPU-bound. Forty parallel runs thrash the cores and slow every request, so only a few
# run at once; a request that cannot get a slot quickly is served in RRF order instead (degraded, not cached).
_RERANK_GATE = threading.BoundedSemaphore(max(1, config.RERANK_CONCURRENCY))


def _minmax(values: list[float]) -> list[float]:
    low, high = min(values), max(values)
    return [1.0] * len(values) if high == low else [(v - low) / (high - low) for v in values]


def hybrid_search(session, embedder, caller, query: str, top_k: int = 10,
                  filters: SearchFilters | None = None, reranker=None, recency_weight: float = 0.0,
                  candidates: int = 50, rrf_k: int = 60, rerank_pool: int = 30,
                  half_life_days: float = 30.0, now: datetime | None = None) -> dict:
    degraded: list[str] = []
    with stage("bm25"):
        keyword = keyword_search(session, caller, query, candidates, filters)
    try:
        with stage("vector"):
            semantic = semantic_search(session, embedder, caller, query, candidates, filters)
    except Exception:
        semantic = []
        degraded.append("semantic_unavailable")  # fall back to keyword-only

    with stage("fuse"):
        fused = rrf([[r["document_id"] for r in keyword], [r["document_id"] for r in semantic]], rrf_k)
        ranked = sorted(fused, key=fused.get, reverse=True)
        pool = ranked[: max(top_k, rerank_pool)]
        docs = load_documents(session, pool)
        pool = [d for d in pool if d in docs]
    snippets = {r["document_id"]: r["snippet"] for r in keyword}

    rerank_scores: list[float] | None = None
    if reranker is not None and pool:
        if not _RERANK_GATE.acquire(timeout=config.RERANK_WAIT_SECONDS):
            degraded.append("rerank_busy")  # fall back to RRF order
        else:
            try:
                with stage("rerank"):
                    rerank_scores = reranker.score(
                        query, [f"{docs[d]['title']}. {docs[d]['content'][:config.RERANK_MAX_CHARS]}" for d in pool])
            except Exception:
                degraded.append("rerank_unavailable")  # fall back to RRF order
            finally:
                _RERANK_GATE.release()

    if rerank_scores is not None:
        relevance = _minmax(rerank_scores)
    else:
        top = max((fused[d] for d in pool), default=1.0)
        relevance = [fused[d] / top for d in pool]

    now = now or datetime.now(timezone.utc).replace(tzinfo=None)
    results = []
    for i, doc_id in enumerate(pool):
        updated = docs[doc_id]["updated"]
        age_days = max(0.0, (now - updated).total_seconds() / 86400) if updated else 0.0
        recency = 0.5 ** (age_days / half_life_days)
        results.append({
            "document_id": doc_id,
            "title": docs[doc_id]["title"],
            "source": docs[doc_id]["source"],
            "url": docs[doc_id]["url"],
            "snippet": snippets.get(doc_id) or docs[doc_id]["content"][:200],
            "source_updated_at": updated.isoformat() if updated else None,
            "score": (1 - recency_weight) * relevance[i] + recency_weight * recency,
            "signals": {"rrf": fused[doc_id], "rerank": rerank_scores[i] if rerank_scores else None,
                        "recency": recency},
        })
    results.sort(key=lambda r: r["score"], reverse=True)  # stable: ties keep RRF order
    return {"results": results[:top_k], "total_candidates": len(fused), "degraded": degraded,
            "reranked": rerank_scores is not None}

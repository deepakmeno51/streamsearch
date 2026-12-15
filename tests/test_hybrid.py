from datetime import date, datetime

import pytest
from helpers import api, caller, provision

from streamsearch.api.main import create_app
from streamsearch.db import make_session_factory
from streamsearch.embeddings import HashEmbedder
from streamsearch.fusion import rrf
from streamsearch.hybrid import hybrid_search
from streamsearch.ingestion.service import ingest_event
from streamsearch.rerank import OverlapReranker
from streamsearch.schemas import SearchFilters
from streamsearch.workers.indexer import index_batch
from streamsearch.workers.processor import process_batch

EMB = HashEmbedder()
NOW = datetime(2026, 12, 12)


@pytest.fixture
def factory(tmp_path):
    return make_session_factory(f"sqlite:///{tmp_path}/h.db")


def ev(rid, title, content="", when="2026-12-11T10:00:00Z", tenant="t1", source="github"):
    return {"event_id": rid, "event_type": "document.updated", "source": source, "source_record_id": rid,
            "tenant_id": tenant, "occurred_at": when, "version": 1,
            "payload": {"title": title, "content": content, "url": f"https://x/{rid}"}}


def load(factory, *events):
    with factory() as s:
        for e in events:
            ingest_event(s, e)
    process_batch(factory)
    index_batch(factory, EMB)


def hybrid(factory, query, tenant="t1", embedder=EMB, **kw):
    with factory() as s:
        return hybrid_search(s, embedder, caller(tenant), query, now=NOW, **kw)


def titles(out):
    return [r["title"] for r in out["results"]]


def test_rrf_math():
    scores = rrf([["a", "b"], ["a", "c"]], k=60)
    assert scores["a"] == pytest.approx(2 / 61)
    assert scores["b"] == pytest.approx(1 / 62)
    assert rrf([["a", "b"], ["b", "a"]])["a"] == pytest.approx(rrf([["a", "b"], ["b", "a"]])["b"])


def test_consensus_document_ranks_first(factory):
    load(factory, ev("a", "Connection pool exhaustion", "connection pool limit reached"),
         ev("b", "Connection error", "timeout on network"), ev("c", "Pool party", "swimming"))
    assert titles(hybrid(factory, "connection pool"))[0] == "Connection pool exhaustion"


def test_date_filter_applies_to_all_modes(factory):
    load(factory, ev("old", "Pool old", "pool", when="2026-01-01T00:00:00Z"),
         ev("new", "Pool new", "pool", when="2026-12-11T00:00:00Z"))
    f = SearchFilters(date_from=date(2026, 6, 1))
    assert titles(hybrid(factory, "pool", filters=f)) == ["Pool new"]
    f = SearchFilters(date_to=date(2026, 6, 1))
    assert titles(hybrid(factory, "pool", filters=f)) == ["Pool old"]


def test_recency_breaks_ties_toward_newer(factory):
    load(factory, ev("old", "Pool exhaustion", "same text", when="2026-01-01T00:00:00Z"),
         ev("new", "Pool exhaustion", "same text", when="2026-12-11T00:00:00Z"))
    out = hybrid(factory, "pool exhaustion", recency_weight=0.3)
    assert out["results"][0]["source_updated_at"].startswith("2026-12-11")
    assert out["results"][0]["signals"]["recency"] > out["results"][1]["signals"]["recency"]


def test_reranker_reorders_pool(factory):
    class Prefer:
        def score(self, query, texts):
            return [10.0 if "winner" in t else 0.0 for t in texts]

    load(factory, ev("a", "Pool exhaustion", "alpha"), ev("b", "Pool exhaustion", "winner"))
    out = hybrid(factory, "pool exhaustion", reranker=Prefer())
    assert out["reranked"]
    assert out["results"][0]["url"].endswith("/b")


def test_reranker_failure_falls_back_to_rrf(factory):
    class Broken:
        def score(self, query, texts):
            raise RuntimeError("model gone")

    load(factory, ev("a", "Pool exhaustion", "x"))
    out = hybrid(factory, "pool", reranker=Broken())
    assert out["degraded"] == ["rerank_unavailable"] and len(out["results"]) == 1


def test_vector_failure_falls_back_to_keyword(factory):
    class Down:
        def embed(self, texts):
            raise ConnectionError("down")

    load(factory, ev("a", "Pool exhaustion", "x"))
    out = hybrid(factory, "pool", embedder=Down())
    assert out["degraded"] == ["semantic_unavailable"] and titles(out) == ["Pool exhaustion"]


def test_hybrid_respects_tenant_isolation(factory):
    load(factory, ev("a", "Secret pool", tenant="t1"), ev("b", "Other pool", tenant="t2"))
    assert titles(hybrid(factory, "pool", tenant="t2")) == ["Other pool"]


def test_search_endpoint(tmp_path):
    url = f"sqlite:///{tmp_path}/api.db"
    client = api(create_app(url, embedder=EMB, reranker=OverlapReranker(), rate_limit_per_min=0), provision(url, "t1")[1])
    load(make_session_factory(url), ev("a", "Connection pool exhaustion", "pool"), ev("b", "Cache miss", "layer"))
    body = {"query": "connection pool", "rerank": True, "filters": {"source": ["github"]}}
    data = client.post("/api/v1/search", json=body).json()
    assert data["retrieval_mode"] == "hybrid" and data["results"][0]["title"] == "Connection pool exhaustion"
    assert data["metadata"]["reranking_enabled"] is True and data["metadata"]["degraded"] == []
    assert client.post("/api/v1/search/keyword", json={"query": "cache"}).json()["retrieval_mode"] == "keyword"

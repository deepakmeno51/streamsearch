import pytest
from helpers import api, caller, provision

from streamsearch import broker
from streamsearch.db import make_session_factory
from streamsearch.embeddings import HashEmbedder
from streamsearch.ingestion.service import ingest_event
from streamsearch.retrieval import keyword_search, semantic_search
from streamsearch.schemas import SearchFilters
from streamsearch.workers.indexer import GROUP, index_batch
from streamsearch.workers.processor import process_batch

EMB = HashEmbedder()


@pytest.fixture
def factory(tmp_path):
    return make_session_factory(f"sqlite:///{tmp_path}/s.db")


def ev(rid, title, content="body", version=1, kind="document.updated", tenant="t1", source="github"):
    return {
        "event_id": f"{rid}-{version}", "event_type": kind, "source": source, "source_record_id": rid,
        "tenant_id": tenant, "occurred_at": "2026-12-11T10:00:00Z", "version": version,
        "payload": None if kind == "document.deleted" else {"title": title, "content": content, "url": f"https://x/{rid}"},
    }


def run(factory, *events):
    with factory() as s:
        for e in events:
            ingest_event(s, e)
    process_batch(factory)
    index_batch(factory, EMB)


def kw(factory, q, tenant="t1", **kwargs):
    with factory() as s:
        return keyword_search(s, caller(tenant), q, **kwargs)


def sem(factory, q, tenant="t1", **kwargs):
    with factory() as s:
        return semantic_search(s, EMB, caller(tenant), q, **kwargs)


def test_keyword_finds_indexed_document(factory):
    run(factory, ev("a", "Connection pool exhaustion", "pool runs dry under load"), ev("b", "Kafka lag", "consumer behind"))
    results = kw(factory, "connection pool")
    assert results[0]["title"] == "Connection pool exhaustion"
    assert all(r["title"] != "Kafka lag" for r in results)


def test_stemming_matches_variants(factory):
    run(factory, ev("a", "Connections exhausted"))
    assert kw(factory, "connection")


def test_update_replaces_old_version(factory):
    run(factory, ev("a", "Redis eviction policy"))
    run(factory, ev("a", "Kafka rebalance storm", version=2))
    assert kw(factory, "redis") == []
    assert kw(factory, "kafka")[0]["document_id"]
    with factory() as s:
        assert s.execute(__import__("sqlalchemy").text("SELECT count(*) FROM fts_documents")).scalar() == 1


def test_delete_removes_from_both_indexes(factory):
    run(factory, ev("a", "Postgres vacuum stuck"))
    run(factory, ev("a", "", version=2, kind="document.deleted"))
    assert kw(factory, "vacuum") == []
    assert sem(factory, "postgres vacuum") == []


def test_tenant_isolation(factory):
    run(factory, ev("a", "Secret roadmap", tenant="t1"), ev("b", "Public roadmap", tenant="t2"))
    assert [r["title"] for r in kw(factory, "roadmap", tenant="t1")] == ["Secret roadmap"]
    assert [r["title"] for r in sem(factory, "roadmap", tenant="t2")] == ["Public roadmap"]


def test_semantic_ranks_related_first(factory):
    run(factory, ev("a", "Connection pool exhaustion", "pool connection limit reached"),
        ev("b", "Docker build cache", "layer cache miss on rebuild"))
    assert sem(factory, "connection pool limit")[0]["title"] == "Connection pool exhaustion"


def test_source_filter(factory):
    run(factory, ev("a", "Pool issue", source="GitHub"), ev("b", "Pool issue", source="rss"))
    assert {r["source"] for r in kw(factory, "pool", filters=SearchFilters(source=["rss"]))} == {"rss"}
    assert {r["source"] for r in sem(factory, "pool", filters=SearchFilters(source=["rss"]))} == {"rss"}


def test_replay_keeps_single_copy(factory):
    run(factory, ev("a", "Pool exhaustion"), ev("b", "Cache miss"))
    with factory() as s:
        broker.reset(s, GROUP, "normalised-events", 0)
    index_batch(factory, EMB)
    with factory() as s:
        count = s.execute(__import__("sqlalchemy").text("SELECT count(*) FROM fts_documents")).scalar()
    assert count == 2


def test_embedding_outage_dead_letters_batch(factory):
    class Down:
        def embed(self, texts):
            raise ConnectionError("model service down")

    with factory() as s:
        ingest_event(s, ev("a", "Pool"))
    process_batch(factory)
    sleeps = []
    index_batch(factory, Down(), sleep=sleeps.append)
    assert sleeps == [1, 2, 4, 8]
    with factory() as s:
        assert broker.lag(s, GROUP, "normalised-events") == 0


def test_search_endpoints(tmp_path):
    from streamsearch.api.main import create_app

    url = f"sqlite:///{tmp_path}/api.db"
    client = api(create_app(url, embedder=EMB, rate_limit_per_min=0), provision(url, "t1")[1])
    run(make_session_factory(url), ev("a", "Connection pool exhaustion", "pool runs dry"))
    for mode in ("keyword", "semantic"):
        body = client.post(f"/api/v1/search/{mode}", json={"query": "connection pool"}).json()
        assert body["results"][0]["title"] == "Connection pool exhaustion"
    status = client.get("/api/v1/ingest/status").json()
    assert status["searchable_documents"] == 1 and status["consumer_lag"]["indexer"] == 0

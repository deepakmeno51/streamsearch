"""OpenSearch backend against an in-memory fake: checks our request bodies and the authorisation logic around them.
It does not prove compatibility with a real OpenSearch cluster."""
import pytest

pytest.importorskip("opensearchpy")

from fake_opensearch import FakeOpenSearch  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from helpers import EMB, api, caller, pipeline, provision  # noqa: E402
from sqlalchemy import func, select, text  # noqa: E402

from streamsearch import config  # noqa: E402
from streamsearch.api.main import create_app  # noqa: E402
from streamsearch.db import DocumentACL, DocVector, make_session_factory  # noqa: E402
from streamsearch.hybrid import hybrid_search  # noqa: E402
from streamsearch.ingestion.service import document_id, ingest_event  # noqa: E402
from streamsearch.opensearch_index import OpenSearchIndex, set_index  # noqa: E402
from streamsearch.retrieval import keyword_search, semantic_search  # noqa: E402
from streamsearch.schemas import SearchFilters  # noqa: E402
from streamsearch.workers.indexer import index_batch  # noqa: E402
from streamsearch.workers.processor import process_batch  # noqa: E402


@pytest.fixture
def fake(monkeypatch):
    client = FakeOpenSearch()
    set_index(OpenSearchIndex(client, "streamsearch"))
    monkeypatch.setattr(config, "INDEX_BACKEND", "opensearch")
    yield client
    set_index(None)


@pytest.fixture
def factory(tmp_path, fake):
    return make_session_factory(f"sqlite:///{tmp_path}/o.db")


def ev(rid, title="Pool exhaustion", content="pool", version=1, kind="document.updated", source="github", when="2026-12-11T10:00:00Z"):
    return {"event_id": f"{rid}-{version}", "event_type": kind, "source": source, "source_record_id": rid,
            "tenant_id": "t1", "occurred_at": when, "version": version,
            "payload": None if kind == "document.deleted" else {"title": title, "content": content, "url": f"https://x/{rid}"}}


def load(factory, *events):
    with factory() as s:
        for e in events:
            ingest_event(s, e)
    process_batch(factory, limit=500)
    index_batch(factory, EMB, limit=500)


def kw(factory, q, tenant="t1", **kw):
    with factory() as s:
        return keyword_search(s, caller(tenant), q, **kw)


def sem(factory, q, tenant="t1", **kw):
    with factory() as s:
        return semantic_search(s, EMB, caller(tenant), q, **kw)


def test_documents_go_to_opensearch_not_the_sql_index(factory, fake):
    load(factory, ev("a"), ev("b"))
    assert len(fake.docs) == 2
    with factory() as s:
        assert s.execute(text("SELECT count(*) FROM fts_documents")).scalar() == 0
        assert s.scalar(select(func.count()).select_from(DocVector)) == 0
    mapping = fake.created["streamsearch"]
    assert mapping["settings"]["index"]["knn"] is True
    vector = mapping["mappings"]["properties"]["embedding"]
    assert vector["dimension"] == 128 and vector["method"]["engine"] == "lucene"


def test_keyword_and_semantic_queries_are_tenant_filtered(factory, fake):
    load(factory, ev("a", "Connection pool exhaustion", "pool limit reached"), ev("b", "Cache miss", "layer rebuild"))
    assert [r["title"] for r in kw(factory, "connection pool")] == ["Connection pool exhaustion"]
    assert sem(factory, "pool limit")[0]["title"] == "Connection pool exhaustion"
    assert 0.0 < sem(factory, "pool limit")[0]["score"] <= 1.0
    for body in fake.requests:
        clauses = body["query"]["bool"]["filter"] if "bool" in body["query"] else body["query"]["knn"]["embedding"]["filter"]["bool"]["filter"]
        assert {"term": {"tenant_id": "t1"}} in clauses
    assert kw(factory, "pool", tenant="other") == [] and sem(factory, "pool", tenant="other") == []


def test_hybrid_search_combines_both(factory):
    load(factory, ev("a", "Connection pool exhaustion", "connection pool limit"), ev("b", "Pool party", "swimming"))
    with factory() as s:
        out = hybrid_search(s, EMB, caller("t1"), "connection pool")
    assert out["results"][0]["title"] == "Connection pool exhaustion" and out["degraded"] == []


def test_vector_failure_falls_back_to_keyword(factory, fake):
    load(factory, ev("a"))
    fake.fail_knn = True
    with factory() as s:
        out = hybrid_search(s, EMB, caller("t1"), "pool")
    assert out["degraded"] == ["semantic_unavailable"] and len(out["results"]) == 1


def test_database_acl_filters_results_and_the_window_widens(factory, fake):
    load(factory, *[ev(f"secret{i}", "Pool secret", "pool pool pool") for i in range(55)],
         *[ev(f"open{i}", "Pool note", "pool") for i in range(3)])
    with factory() as s:
        ids = [document_id("t1", "github", f"secret{i}") for i in range(55)]
        s.query(DocumentACL).filter(DocumentACL.document_id.in_(ids)).delete(synchronize_session=False)
        s.commit()
    fake.requests.clear()
    results = kw(factory, "pool", top_k=3)
    assert {r["title"] for r in results} == {"Pool note"} and len(results) == 3
    assert [b["size"] for b in fake.requests] == [50, 200]


def test_update_delete_and_filters(factory, fake):
    load(factory, ev("a", "Redis eviction policy", source="GitHub", when="2026-01-01T00:00:00Z"))
    load(factory, ev("a", "Kafka rebalance storm", version=2, source="GitHub", when="2026-12-01T00:00:00Z"))
    assert [r["title"] for r in kw(factory, "kafka")] == ["Kafka rebalance storm"] and kw(factory, "redis") == []
    assert kw(factory, "kafka", filters=SearchFilters(source=["rss"])) == []
    assert len(kw(factory, "kafka", filters=SearchFilters(source=["github"]))) == 1
    body = fake.requests[-1]["query"]["bool"]["filter"]
    assert {"terms": {"source": ["github"]}} in body
    load(factory, ev("a", version=3, kind="document.deleted", source="GitHub"))
    assert kw(factory, "kafka") == [] and fake.docs == {}


def test_status_counts_documents_in_opensearch(tmp_path, fake):
    url = f"sqlite:///{tmp_path}/s.db"
    app = create_app(url, embedder=EMB, rate_limit_per_min=0, cache_ttl=0)
    client = api(app, provision(url, "t1")[1])
    client.post("/api/v1/ingest/events", json=[{k: v for k, v in ev("a").items() if k != "tenant_id"}])
    pipeline(url)
    assert client.get("/api/v1/ingest/status").json()["searchable_documents"] == 1
    found = client.post("/api/v1/search", json={"query": "pool"}).json()["results"]
    assert len(found) == 1 and isinstance(TestClient, type)

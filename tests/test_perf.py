import time
from types import SimpleNamespace

import pytest
from helpers import EMB, api, caller, pipeline, provision

from streamsearch.api.main import create_app
from streamsearch.cache import QueryCache
from streamsearch.db import DocumentACL, make_session_factory
from streamsearch.embeddings import CachedQueryEmbedder
from streamsearch.ingestion.service import document_id, ingest_event
from streamsearch.retrieval import semantic_search
from streamsearch.telemetry import request_timings, stage
from streamsearch.workers.indexer import index_batch
from streamsearch.workers.processor import process_batch


def doc(rid="d1", title="Secret pool plan", version=1, kind="document.updated", content="pool details"):
    return {"event_id": f"{rid}-{version}", "event_type": kind, "source": "github", "source_record_id": rid,
            "occurred_at": "2026-12-11T10:00:00Z", "version": version,
            "payload": None if kind == "document.deleted" else {"title": title, "content": content}}


@pytest.fixture
def world(tmp_path):
    url = f"sqlite:///{tmp_path}/perf.db"
    app = create_app(url, embedder=EMB, rate_limit_per_min=0, cache_ttl=60)
    return SimpleNamespace(url=url, app=app)


def post(world, key, *events):
    api(world.app, key).post("/api/v1/ingest/events", json=list(events))
    pipeline(world.url)


def search(client, q="pool", **kw):
    return client.post("/api/v1/search", json={"query": q, **kw}).json()


def test_second_identical_search_hits_cache_and_reports_timings(world):
    _, key, _ = provision(world.url, "t1")
    post(world, key, doc())
    c = api(world.app, key)
    first, second = search(c), search(c, q="  POOL ")  # normalised to the same key
    assert first["metadata"]["cache_hit"] is False and second["metadata"]["cache_hit"] is True
    assert second["results"] == first["results"]
    assert {"bm25", "vector", "embed", "fuse", "total"} <= set(first["metadata"]["timings_ms"])


def test_new_document_invalidates_cache(world):
    _, key, _ = provision(world.url, "t1")
    post(world, key, doc("a"))
    c = api(world.app, key)
    assert len(search(c)["results"]) == 1
    post(world, key, doc("b", title="Another pool issue"))
    again = search(c)
    assert again["metadata"]["cache_hit"] is False and len(again["results"]) == 2


def test_permission_revoke_invalidates_cache(world):
    _, owner, _ = provision(world.url, "t1")
    _, viewer, _ = provision(world.url, "t1", "viewer")
    post(world, owner, doc())
    v, admin = api(world.app, viewer), api(world.app, owner)
    assert len(search(v)["results"]) == 1 and search(v)["metadata"]["cache_hit"] is True
    did = search(v)["results"][0]["document_id"]
    admin.delete(f"/api/v1/permissions/{admin.get(f'/api/v1/documents/{did}/permissions').json()[0]['id']}")
    assert search(v)["results"] == []


def test_cache_is_not_shared_across_permission_scopes(world):
    _, owner, _ = provision(world.url, "t1")
    member_id, member, _ = provision(world.url, "t1", "viewer", "member@t1.test")
    _, outsider, _ = provision(world.url, "t1", "viewer", "outsider@t1.test")
    post(world, owner, doc())
    admin = api(world.app, owner)
    did = search(admin)["results"][0]["document_id"]
    admin.delete(f"/api/v1/permissions/{admin.get(f'/api/v1/documents/{did}/permissions').json()[0]['id']}")
    admin.post("/api/v1/permissions", json={"document_id": did, "principal": "group:eng"})
    admin.post("/api/v1/groups/eng/members", json={"user_id": member_id})
    assert len(search(api(world.app, member))["results"]) == 1  # now cached for the member's scope
    assert search(api(world.app, outsider))["results"] == []


def test_delete_event_hides_document_immediately(world):
    _, key, _ = provision(world.url, "t1")
    post(world, key, doc())
    c = api(world.app, key)
    assert len(search(c)["results"]) == 1
    c.post("/api/v1/ingest/events", json=[doc(version=2, kind="document.deleted")])  # indexer has not run
    assert search(c)["results"] == []


def test_cache_can_be_disabled(tmp_path):
    url = f"sqlite:///{tmp_path}/nc.db"
    app = create_app(url, embedder=EMB, rate_limit_per_min=0, cache_ttl=0)
    key = provision(url, "t1")[1]
    c = api(app, key)
    c.post("/api/v1/ingest/events", json=[doc()])
    pipeline(url)
    assert [search(c)["metadata"]["cache_hit"] for _ in range(2)] == [False, False]


def test_degraded_results_are_not_cached(tmp_path):
    class Down:
        def embed(self, texts):
            raise ConnectionError("down")

    url = f"sqlite:///{tmp_path}/dg.db"
    app = create_app(url, embedder=Down(), rate_limit_per_min=0, cache_ttl=60)
    key = provision(url, "t1")[1]
    c = api(app, key)
    c.post("/api/v1/ingest/events", json=[doc()])
    pipeline(url)
    first, second = search(c), search(c)
    assert first["metadata"]["degraded"] == ["semantic_unavailable"] and len(first["results"]) == 1
    assert second["metadata"]["cache_hit"] is False


def test_semantic_search_sees_updates(tmp_path):
    factory = make_session_factory(f"sqlite:///{tmp_path}/u.db")
    for event in (doc("a", "Redis eviction policy"), doc("a", "Kafka rebalance storm", version=2)):
        with factory() as s:
            ingest_event(s, {**event, "tenant_id": "t1"})
        process_batch(factory)
        index_batch(factory, EMB)
        with factory() as s:
            assert semantic_search(s, EMB, caller("t1"), "anything")[0]["title"] == event["payload"]["title"]


def test_semantic_widens_scan_when_best_matches_are_forbidden(tmp_path):
    factory = make_session_factory(f"sqlite:///{tmp_path}/w.db")
    with factory() as s:
        for i in range(12):
            ingest_event(s, {**doc(f"secret{i}", "Pool exhaustion secret", content="pool exhaustion pool"), "tenant_id": "t1"})
        for i in range(18):
            ingest_event(s, {**doc(f"open{i}", "Pool notes", content="notes"), "tenant_id": "t1"})
    process_batch(factory, limit=100)
    index_batch(factory, EMB, limit=100)
    with factory() as s:
        ids = [document_id("t1", "github", f"secret{i}") for i in range(12)]
        s.query(DocumentACL).filter(DocumentACL.document_id.in_(ids)).delete(synchronize_session=False)
        s.commit()
    with factory() as s:
        results = semantic_search(s, EMB, caller("t1"), "pool exhaustion", top_k=5, min_scan=3)
    assert len(results) == 5 and {r["title"] for r in results} == {"Pool notes"}


def test_metrics_ops_summary_and_dashboard(world):
    _, key, _ = provision(world.url, "t1")
    post(world, key, doc())
    c = api(world.app, key)
    for _ in range(3):
        search(c)
    text = c.get("/metrics").text
    assert "ss_search_cache_total" in text and "ss_http_requests_total" in text and "ss_search_stage_seconds" in text
    summary = c.get("/api/v1/ops/summary").json()
    assert summary["search_latency_ms"]["all"]["samples"] == 3
    assert summary["cache"]["hits"] == 2 and summary["indexing_latency_s"]["samples"] == 1
    assert api(world.app).get("/dashboard").status_code == 200


def test_query_cache_ttl_and_lru():
    now = [0.0]
    cache = QueryCache(ttl_seconds=10, max_entries=2, clock=lambda: now[0])
    cache.put("a", 1), cache.put("b", 2), cache.put("c", 3)
    assert cache.get("a") is None and cache.get("b") == 2  # a evicted
    now[0] = 11
    assert cache.get("b") is None  # expired
    assert cache.stats()["misses"] == 2


def test_cached_embedder_calls_inner_once():
    calls = []

    class Inner:
        def embed(self, texts):
            calls.append(texts)
            return [[1.0]] * len(texts)

    embedder = CachedQueryEmbedder(Inner())
    embedder.embed(["q"]), embedder.embed(["q"]), embedder.embed(["x", "y"])
    assert len(calls) == 2


def test_stage_records_timings():
    with request_timings() as timings:
        with stage("work"):
            time.sleep(0.01)
    assert timings["work"] >= 10

"""Fault injection: crashes, duplicates, reordering, outages. Each test names the guarantee it protects."""
import pytest
from helpers import EMB, api, caller, pipeline, provision
from sqlalchemy import func, select, text
from sqlalchemy.exc import OperationalError

from streamsearch import broker
from streamsearch.api.main import create_app
from streamsearch.cache import QueryCache
from streamsearch.db import DocVector, EventLog, make_session_factory
from streamsearch.ingestion.service import ingest_event
from streamsearch.retrieval import keyword_search
from streamsearch.workers import indexer
from streamsearch.workers.indexer import GROUP, index_batch
from streamsearch.workers.processor import process_batch, process_event


def ev(rid, title="Pool exhaustion", content="pool", version=1):
    return {"event_id": f"{rid}-{version}", "event_type": "document.updated", "source": "github",
            "source_record_id": rid, "tenant_id": "t1", "occurred_at": "2026-12-11T10:00:00Z", "version": version,
            "payload": {"title": title, "content": content}}


def seed(factory, *events):
    with factory() as s:
        for e in events:
            ingest_event(s, e)


def count_topic(factory, topic):
    with factory() as s:
        return s.scalar(select(func.count()).select_from(EventLog).where(EventLog.topic == topic))


@pytest.fixture
def factory(tmp_path):
    return make_session_factory(f"sqlite:///{tmp_path}/f.db")


def test_processor_killed_mid_event_resumes_without_duplicates(factory):
    """At-least-once delivery with transactional effects: a crash loses nothing and duplicates nothing."""
    seed(factory, *[ev(f"r{i}") for i in range(6)])
    calls = []

    def killed_on_third(session, row):
        out = process_event(session, row)
        calls.append(1)
        if len(calls) == 3:
            raise SystemExit("kill -9")  # after the effects were staged, before the commit
        return out

    with pytest.raises(SystemExit):
        process_batch(factory, handler=killed_on_third)
    process_batch(factory)  # restarted worker
    assert count_topic(factory, "normalised-events") == 6
    with factory() as s:
        assert broker.lag(s, "processor", "raw-events") == 0


def test_indexer_killed_mid_batch_resumes_without_duplicates(factory, monkeypatch):
    seed(factory, *[ev(f"r{i}") for i in range(6)])
    process_batch(factory)
    real, calls = indexer.upsert, []

    def killed_on_third(session, event, vector):
        out = real(session, event, vector)
        calls.append(1)
        if len(calls) == 3:
            raise SystemExit("kill -9")
        return out

    monkeypatch.setattr(indexer, "upsert", killed_on_third)
    with pytest.raises(SystemExit):
        index_batch(factory, EMB)
    monkeypatch.setattr(indexer, "upsert", real)
    index_batch(factory, EMB)
    with factory() as s:
        assert s.execute(text("SELECT count(*) FROM fts_documents")).scalar() == 6
        assert s.scalar(select(func.count()).select_from(DocVector)) == 6


def test_out_of_order_delivery_converges_to_latest_version(factory):
    seed(factory, ev("a", "Final title", "newest text", version=3), ev("a", "Old title", "old text", version=2),
         ev("a", "Oldest title", "oldest text", version=1))
    process_batch(factory)
    index_batch(factory, EMB)
    with factory() as s:
        assert [r["title"] for r in keyword_search(s, caller("t1"), "title")] == ["Final title"]


def test_indexer_ignores_stale_event_after_newer_one(factory):
    seed(factory, ev("a", version=2))
    process_batch(factory)
    index_batch(factory, EMB)
    with factory() as s:
        stale = {"document_id": s.scalars(select(DocVector.document_id)).first(), "tenant_id": "t1", "source": "github",
                 "version": 1, "title": "stale", "content": "stale", "url": None}
        assert indexer.upsert(s, stale, EMB.embed(["x"])[0]) == "skipped"


def test_embedding_outage_then_recovery_by_replay(factory):
    class Down:
        def embed(self, texts):
            raise TimeoutError("embedding service timed out")

    seed(factory, ev("a"), ev("b"))
    process_batch(factory)
    index_batch(factory, Down(), sleep=lambda s: None)
    assert count_topic(factory, "dead-letter-events") == 2
    with factory() as s:
        assert keyword_search(s, caller("t1"), "pool") == []
        broker.reset(s, GROUP, "normalised-events", 0)  # operator replays after the service is back
    index_batch(factory, EMB)
    with factory() as s:
        assert len(keyword_search(s, caller("t1"), "pool")) == 2


def test_replay_of_indexed_events_does_no_inference(factory):
    seed(factory, *[ev(f"r{i}") for i in range(5)])
    process_batch(factory)
    index_batch(factory, EMB)
    with factory() as s:
        broker.reset(s, GROUP, "normalised-events", 0)

    class MustNotRun:
        def embed(self, texts):
            raise AssertionError("replay should not embed already indexed documents")

    index_batch(factory, MustNotRun())
    with factory() as s:
        assert broker.lag(s, GROUP, "normalised-events") == 0 and len(keyword_search(s, caller("t1"), "pool")) == 5


def test_cache_failure_is_bypassed(tmp_path, monkeypatch):
    url = f"sqlite:///{tmp_path}/c.db"
    client = api(create_app(url, embedder=EMB, rate_limit_per_min=0, cache_ttl=60), provision(url, "t1")[1])
    client.post("/api/v1/ingest/events", json=[{k: v for k, v in ev("a").items() if k != "tenant_id"}])
    pipeline(url)

    def boom(*args, **kwargs):
        raise RuntimeError("cache backend down")

    monkeypatch.setattr(QueryCache, "get", boom)
    monkeypatch.setattr(QueryCache, "put", boom)
    response = client.post("/api/v1/search", json={"query": "pool"})
    assert response.status_code == 200 and len(response.json()["results"]) == 1


def test_database_outage_fails_closed(tmp_path, monkeypatch):
    url = f"sqlite:///{tmp_path}/d.db"
    client = api(create_app(url, embedder=EMB, rate_limit_per_min=0), provision(url, "t1")[1])

    def db_down(*args, **kwargs):
        raise OperationalError("SELECT", {}, Exception("disk I/O error"))

    monkeypatch.setattr("streamsearch.api.main.authenticate", db_down)
    response = client.post("/api/v1/search", json={"query": "pool"})
    assert response.status_code == 503 and "results" not in response.json()

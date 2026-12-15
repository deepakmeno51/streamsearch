"""Indexing worker: normalised-events -> FTS5 + vectors; deletion-events -> removal."""
import argparse
import threading
import time

import numpy as np
from prometheus_client import start_http_server
from sqlalchemy import text

from streamsearch import broker, config, metrics
from streamsearch.cache import bump_generation
from streamsearch.db import Document, DocVector, ProcessingJob, dialect, make_session_factory, utcnow
from streamsearch.embeddings import build_embedder
from streamsearch.opensearch_index import get_index
from streamsearch.workers.processor import dead_letter

GROUP = "indexer"


def _write_sql_index(session, event: dict, vector: list[float]) -> None:
    params = {"d": event["document_id"], "t": event["tenant_id"], "s": event["source"],
              "title": event["title"], "content": event["content"], "u": event["url"]}
    if dialect(session) == "postgresql":
        session.execute(text(
            "INSERT INTO fts_documents(document_id, tenant_id, source, url, title, content) "
            "VALUES (:d, :t, :s, :u, :title, :content) ON CONFLICT (document_id) DO UPDATE SET "
            "tenant_id = EXCLUDED.tenant_id, source = EXCLUDED.source, url = EXCLUDED.url, "
            "title = EXCLUDED.title, content = EXCLUDED.content"), params)
    else:
        session.execute(text("DELETE FROM fts_documents WHERE document_id = :d"), params)
        session.execute(text(
            "INSERT INTO fts_documents(title, content, document_id, tenant_id, source, url) "
            "VALUES (:title, :content, :d, :t, :s, :u)"), params)
    blob = np.asarray(vector, dtype=np.float32).tobytes()
    row = session.get(DocVector, event["document_id"])
    if row:
        row.version, row.embedding, row.source = event["version"], blob, event["source"]
    else:
        session.add(DocVector(document_id=event["document_id"], tenant_id=event["tenant_id"],
                              source=event["source"], version=event["version"], embedding=blob))


def upsert(session, event: dict, vector: list[float]) -> str:
    doc = session.get(Document, event["document_id"])
    if doc is None or doc.indexed_version >= event["version"]:
        return "skipped"
    if config.INDEX_BACKEND == "opensearch":
        get_index().write(event["document_id"], {
            "document_id": event["document_id"], "tenant_id": event["tenant_id"], "source": event["source"],
            "url": event["url"], "title": event["title"], "content": event["content"], "version": event["version"],
            "source_updated_at": doc.source_updated_at.isoformat() if doc.source_updated_at else None,
            "embedding": [float(x) for x in vector]})
    else:
        _write_sql_index(session, event, vector)
    doc.indexed_version = event["version"]
    doc.indexed_at = utcnow()
    bump_generation(session, doc.tenant_id)
    if doc.received_at:
        metrics.INDEX_LATENCY.observe(max(0.0, (doc.indexed_at.replace(tzinfo=None) - doc.received_at).total_seconds()))
    return "done"


def remove(session, document_id: str, version: int) -> str:
    doc = session.get(Document, document_id)
    if doc is None or doc.indexed_version >= version:
        return "skipped"
    if config.INDEX_BACKEND == "opensearch":
        get_index().delete(document_id)
    else:
        session.execute(text("DELETE FROM fts_documents WHERE document_id = :d"), {"d": document_id})
        row = session.get(DocVector, document_id)
        if row:
            session.delete(row)
    doc.indexed_version = version
    doc.indexed_at = utcnow()
    bump_generation(session, doc.tenant_id)
    return "done"


def _embed_with_retry(embedder, texts, max_retries, sleep):
    attempts = 0
    while True:
        attempts += 1
        try:
            with metrics.EMBED_SECONDS.time():
                return embedder.embed(texts)
        except Exception:
            if attempts > max_retries:
                raise
            metrics.RETRIES.labels("indexer").inc()
            sleep(2 ** (attempts - 1))


def _needs_index(session, row) -> bool:
    doc = session.get(Document, row.key)
    return doc is not None and doc.indexed_version < row.payload["version"]


def index_batch(factory, embedder, limit: int = 64, max_retries: int = 4, sleep=time.sleep) -> int:
    handled = 0
    with factory() as session:
        rows = broker.poll(session, GROUP, "normalised-events", limit)
        if rows:
            # Only embed events that change the index. A replay of already-indexed events costs lookups, not inference.
            fresh = [r for r in rows if _needs_index(session, r)]
            vectors: dict[int, list[float]] = {}
            failure = None
            if fresh:
                texts = [f"{r.payload['title']}. {r.payload['content']}" for r in fresh]
                try:
                    vectors = dict(zip([r.offset for r in fresh],
                                       _embed_with_retry(embedder, texts, max_retries, sleep)))  # one batched call
                except Exception as exc:
                    failure = exc
            for r in rows:
                try:
                    if failure is not None and r in fresh:
                        dead_letter(session, r, failure, max_retries + 1, stage="index")
                        metrics.DEAD_LETTERS.labels("indexer").inc()
                    else:
                        status = upsert(session, r.payload, vectors[r.offset]) if r.offset in vectors else "skipped"
                        metrics.EVENTS.labels("indexer", status).inc()
                        session.add(ProcessingJob(event_offset=r.offset, document_id=r.key, stage="index", status=status))
                except Exception as exc:
                    session.rollback()
                    dead_letter(session, r, exc, 1, stage="index")
                    metrics.DEAD_LETTERS.labels("indexer").inc()
                broker.settle(session, GROUP, "normalised-events", r)
                handled += 1
        for r in broker.poll(session, GROUP, "deletion-events", limit):
            try:
                status = remove(session, r.key, r.payload["version"])
                session.add(ProcessingJob(event_offset=r.offset, document_id=r.key, stage="index", status=status))
            except Exception as exc:
                session.rollback()
                dead_letter(session, r, exc, 1, stage="index")
            broker.settle(session, GROUP, "deletion-events", r)
            handled += 1
    if handled and config.INDEX_BACKEND == "opensearch":
        get_index().refresh()
    return handled


def run_worker(factory, embedder, stop: threading.Event, interval: float = 0.5) -> None:
    while not stop.is_set():
        handled = index_batch(factory, embedder)
        with factory() as session:
            metrics.LAG.labels(GROUP).set(broker.lag(session, GROUP, "normalised-events"))
        if handled == 0:
            stop.wait(interval)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--replay-from", type=int, default=None)
    parser.add_argument("--metrics-port", type=int, default=9102)
    args = parser.parse_args()
    factory = make_session_factory(config.DATABASE_URL)
    if args.replay_from is not None:
        with factory() as session:
            for topic in ("normalised-events", "deletion-events"):
                broker.reset(session, GROUP, topic, args.replay_from)
    start_http_server(args.metrics_port)
    stop = threading.Event()
    print(f"indexer running (metrics on :{args.metrics_port}) embedder={config.EMBEDDER}, Ctrl+C to stop")
    try:
        run_worker(factory, build_embedder(config.EMBEDDER), stop)
    except KeyboardInterrupt:
        stop.set()


if __name__ == "__main__":
    main()

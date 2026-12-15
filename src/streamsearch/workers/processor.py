"""Processing worker: raw-events -> normalised-events / deletion-events, with retry and dead-lettering."""
import argparse
import hashlib
import html
import re
import threading
import time
from datetime import datetime, timezone

from prometheus_client import start_http_server

from streamsearch import broker, metrics
from streamsearch.config import DATABASE_URL
from streamsearch.db import Document, EventLog, ProcessingJob, make_session_factory

GROUP = "processor"
SOURCE_TOPIC = "raw-events"


class PermanentError(Exception):
    """Never retried. Goes straight to dead-letter-events."""


def _clean(text: str) -> str:
    text = text.replace("\x00", "")  # PostgreSQL text columns reject NUL
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", text))).strip()


def normalise(event: dict) -> dict:
    payload = event.get("payload") or {}
    title, content = _clean(payload.get("title", "")), _clean(payload.get("content", ""))
    return {
        "tenant_id": event["tenant_id"],
        "source": event["source"].lower(),
        "source_record_id": event["source_record_id"],
        "version": event["version"],
        "occurred_at": event["occurred_at"],
        "received_at": event["received_at"],
        "title": title,
        "content": content,
        "url": payload.get("url"),
        "content_hash": hashlib.sha256(content.encode()).hexdigest(),
        "word_count": len(content.split()),
        "allowed_principals": [f"tenant:{event['tenant_id']}"],
        "processed_at": datetime.now(timezone.utc).isoformat(),
    }


def process_event(session, row: EventLog) -> str:
    event = row.payload
    doc = session.get(Document, row.key)
    if doc is None:
        raise PermanentError(f"no document for key {row.key}")
    if doc.processed_version >= event["version"]:
        return "skipped"  # replayed or duplicate delivery
    if event["event_type"] == "document.deleted":
        broker.publish(session, "deletion-events", row.key, {"document_id": row.key, "tenant_id": event["tenant_id"], "version": event["version"]})
    else:
        broker.publish(session, "normalised-events", row.key, {"document_id": row.key, **normalise(event)})
    doc.processed_version = event["version"]
    return "done"


def dead_letter(session, row: EventLog, error: Exception, attempts: int, stage: str = "normalise") -> None:
    broker.publish(
        session, "dead-letter-events", row.key,
        {"source_offset": row.offset, "payload": row.payload, "error": repr(error), "attempts": attempts},
    )
    session.add(ProcessingJob(event_offset=row.offset, document_id=row.key, stage=stage, status="dead_lettered",
                              attempts=attempts, error_message=repr(error)))


def process_batch(factory, handler=process_event, group: str = GROUP, limit: int = 100,
                  max_retries: int = 4, sleep=time.sleep) -> int:
    """Handle up to `limit` events. Effects and the offset commit share one transaction."""
    handled = 0
    with factory() as session:
        for row in broker.poll(session, group, SOURCE_TOPIC, limit):
            attempts = 0
            while True:
                attempts += 1
                try:
                    status = handler(session, row)
                    metrics.EVENTS.labels("processor", status).inc()
                    session.add(ProcessingJob(event_offset=row.offset, document_id=row.key,
                                              status=status, attempts=attempts))
                    break
                except PermanentError as exc:
                    session.rollback()
                    dead_letter(session, row, exc, attempts)
                    metrics.DEAD_LETTERS.labels("processor").inc()
                    break
                except Exception as exc:
                    session.rollback()
                    if attempts > max_retries:
                        dead_letter(session, row, exc, attempts)
                        metrics.DEAD_LETTERS.labels("processor").inc()
                        break
                    metrics.RETRIES.labels("processor").inc()
                    sleep(2 ** (attempts - 1))  # 1, 2, 4, 8 seconds
            broker.settle(session, group, SOURCE_TOPIC, row)
            handled += 1
    return handled


def run_worker(factory, stop: threading.Event, interval: float = 0.5) -> None:
    while not stop.is_set():
        handled = process_batch(factory)
        with factory() as session:
            metrics.LAG.labels(GROUP).set(broker.lag(session, GROUP, SOURCE_TOPIC))
        if handled == 0:
            stop.wait(interval)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--replay-from", type=int, default=None, help="reset committed offset before starting")
    parser.add_argument("--metrics-port", type=int, default=9101)
    args = parser.parse_args()
    factory = make_session_factory(DATABASE_URL)
    if args.replay_from is not None:
        with factory() as session:
            broker.reset(session, GROUP, SOURCE_TOPIC, args.replay_from)
    stop = threading.Event()
    start_http_server(args.metrics_port)
    print(f"processor running (metrics on :{args.metrics_port}), Ctrl+C to stop")
    try:
        run_worker(factory, stop)
    except KeyboardInterrupt:
        stop.set()


if __name__ == "__main__":
    main()

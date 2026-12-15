import pytest

from streamsearch import broker
from streamsearch.db import EventLog, make_session_factory
from streamsearch.ingestion.service import ingest_event
from streamsearch.workers.processor import GROUP, PermanentError, process_batch, process_event


@pytest.fixture
def factory(tmp_path):
    return make_session_factory(f"sqlite:///{tmp_path}/w.db")


def ev(i, version=1, kind="document.updated", content="<p>Pool   exhausted &amp; stuck</p>"):
    return {
        "event_id": f"e{i}-{version}", "event_type": kind, "source": "GitHub",
        "source_record_id": f"r{i}", "tenant_id": "t1", "occurred_at": "2026-12-11T10:00:00Z",
        "version": version, "payload": None if kind == "document.deleted" else {"title": "T", "content": content},
    }


def seed(factory, *events):
    with factory() as s:
        for e in events:
            ingest_event(s, e)


def topic(factory, name):
    with factory() as s:
        return [r.payload for r in s.query(EventLog).filter_by(topic=name).order_by(EventLog.offset)]


def lag(factory):
    with factory() as s:
        return broker.lag(s, GROUP, "raw-events")


def test_normalises_and_publishes(factory):
    seed(factory, ev(1))
    process_batch(factory)
    out = topic(factory, "normalised-events")[0]
    assert out["content"] == "Pool exhausted & stuck"
    assert out["source"] == "github"
    assert out["allowed_principals"] == ["tenant:t1"]


def test_replay_creates_no_duplicates(factory):
    seed(factory, ev(1), ev(2))
    process_batch(factory)
    with factory() as s:
        broker.reset(s, GROUP, "raw-events", 0)
    process_batch(factory)
    assert len(topic(factory, "normalised-events")) == 2


def test_retry_then_success(factory):
    seed(factory, ev(1))
    calls, sleeps = [], []

    def flaky(session, row):
        calls.append(1)
        if len(calls) < 3:
            raise ConnectionError("blip")
        return process_event(session, row)

    process_batch(factory, handler=flaky, sleep=sleeps.append)
    assert sleeps == [1, 2]
    assert len(topic(factory, "normalised-events")) == 1
    assert topic(factory, "dead-letter-events") == []


def test_dead_letter_after_retries(factory):
    seed(factory, ev(1))
    sleeps = []

    def broken(session, row):
        raise ConnectionError("down")

    process_batch(factory, handler=broken, sleep=sleeps.append)
    assert sleeps == [1, 2, 4, 8]
    dead = topic(factory, "dead-letter-events")
    assert len(dead) == 1 and dead[0]["attempts"] == 5
    assert lag(factory) == 0


def test_permanent_error_skips_retries(factory):
    seed(factory, ev(1))
    sleeps = []

    def bad(session, row):
        raise PermanentError("corrupt")

    process_batch(factory, handler=bad, sleep=sleeps.append)
    assert sleeps == []
    assert len(topic(factory, "dead-letter-events")) == 1


def test_resume_after_interruption(factory):
    seed(factory, *[ev(i) for i in range(5)])
    process_batch(factory, limit=2)  # worker stops mid-stream
    assert lag(factory) == 3
    process_batch(factory)  # worker restarts from committed offset
    assert lag(factory) == 0
    assert len(topic(factory, "normalised-events")) == 5


def test_delete_goes_to_deletion_topic(factory):
    seed(factory, ev(1), ev(1, version=2, kind="document.deleted"))
    process_batch(factory)
    assert len(topic(factory, "deletion-events")) == 1
    assert len(topic(factory, "normalised-events")) == 1

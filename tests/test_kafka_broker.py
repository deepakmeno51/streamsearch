"""KafkaBroker against an in-memory fake of confluent-kafka. These tests check our logic and call patterns;
they do not prove compatibility with a real Kafka or Redpanda cluster."""
import pytest

pytest.importorskip("confluent_kafka")

from fake_kafka import FakeCluster, fake_clients  # noqa: E402
from helpers import EMB, caller  # noqa: E402
from sqlalchemy import func, select  # noqa: E402

from streamsearch import broker  # noqa: E402
from streamsearch.db import DocVector, make_session_factory  # noqa: E402
from streamsearch.ingestion.service import ingest_event  # noqa: E402
from streamsearch.kafka_broker import TOPICS, KafkaBroker  # noqa: E402
from streamsearch.retrieval import keyword_search  # noqa: E402
from streamsearch.workers.indexer import GROUP as INDEXER  # noqa: E402
from streamsearch.workers.indexer import index_batch
from streamsearch.workers.processor import GROUP as PROCESSOR  # noqa: E402
from streamsearch.workers.processor import process_batch, process_event


@pytest.fixture
def cluster():
    return FakeCluster()


@pytest.fixture
def kafka(cluster):
    backend = KafkaBroker("fake:9092", partitions=3, clients=fake_clients(cluster))
    broker.set_backend(backend)
    yield backend
    broker.set_backend(None)


@pytest.fixture
def factory(tmp_path, kafka):
    return make_session_factory(f"sqlite:///{tmp_path}/k.db")


def ev(rid, title="Pool exhaustion", version=1):
    return {"event_id": f"{rid}-{version}", "event_type": "document.updated", "source": "github",
            "source_record_id": rid, "tenant_id": "t1", "occurred_at": "2026-12-11T10:00:00Z", "version": version,
            "payload": {"title": title, "content": "pool"}}


def seed(factory, *events):
    with factory() as s:
        return [ingest_event(s, e) for e in events]


def lag(factory, group, topic):
    with factory() as s:
        return broker.lag(s, group, topic)


def test_topics_are_created_with_the_requested_partitions(kafka, cluster):
    assert {t.removeprefix("streamsearch.") for t in cluster.topics} == set(TOPICS)
    assert all(len(parts) == 3 for parts in cluster.topics.values())
    KafkaBroker("fake:9092", clients=fake_clients(cluster))  # second start: topics already exist, no error


def test_same_document_always_lands_in_the_same_partition(factory, cluster):
    seed(factory, ev("a", version=1), ev("a", version=2), ev("a", version=3))
    sizes = sorted(len(p) for p in cluster.topics["streamsearch.raw-events"])
    assert sizes == [0, 0, 3]


def test_pipeline_end_to_end_on_kafka(factory):
    seed(factory, *[ev(f"r{i}") for i in range(6)])
    assert lag(factory, PROCESSOR, "raw-events") == 6
    process_batch(factory)
    assert lag(factory, PROCESSOR, "raw-events") == 0 and lag(factory, INDEXER, "normalised-events") == 6
    index_batch(factory, EMB)
    assert lag(factory, INDEXER, "normalised-events") == 0
    with factory() as s:
        assert len(keyword_search(s, caller("t1"), "pool")) == 6
        assert s.scalar(select(func.count()).select_from(DocVector)) == 6


def test_invalid_event_goes_to_failed_topic(factory, cluster):
    seed(factory, {"event_id": "x", "version": 0, "tenant_id": "t1"})
    assert sum(len(p) for p in cluster.topics["streamsearch.failed-events"]) == 1


def test_crash_after_database_commit_redelivers_without_duplicates(factory, cluster, kafka):
    """The Kafka offset is committed last. Dying between the two redelivers the message; the version check absorbs it."""
    seed(factory, *[ev(f"r{i}") for i in range(4)])
    calls = []
    real_finalize = kafka.finalize

    def die_on_second(group, topic, message):
        calls.append(1)
        if len(calls) == 2:
            raise SystemExit("kill -9 between database commit and offset commit")
        real_finalize(group, topic, message)

    kafka.finalize = die_on_second
    with pytest.raises(SystemExit):
        process_batch(factory)
    kafka.finalize = real_finalize
    kafka._consumers.clear()  # a restarted process has new consumers: they start at the committed offsets
    process_batch(factory)
    assert lag(factory, PROCESSOR, "raw-events") == 0
    normalised = [e for p in cluster.topics["streamsearch.normalised-events"] for e in p]
    assert len(normalised) == 4  # the redelivered event was skipped, not republished
    index_batch(factory, EMB)
    with factory() as s:
        assert len(keyword_search(s, caller("t1"), "pool")) == 4


def test_crash_before_database_commit_loses_nothing(factory, cluster):
    seed(factory, *[ev(f"r{i}") for i in range(4)])
    calls = []

    def killed_on_third(session, row):
        out = process_event(session, row)
        calls.append(1)
        if len(calls) == 3:
            raise SystemExit("kill -9")
        return out

    with pytest.raises(SystemExit):
        process_batch(factory, handler=killed_on_third)
    broker.backend()._consumers.clear()
    process_batch(factory)
    assert lag(factory, PROCESSOR, "raw-events") == 0
    keys = {k for p in cluster.topics["streamsearch.normalised-events"] for k, _ in p}
    assert len(keys) == 4  # every document was published (the killed attempt may have left a duplicate)


def test_dead_letter_and_replay(factory, cluster):
    class Down:
        def embed(self, texts):
            raise TimeoutError("embedding service timed out")

    seed(factory, ev("a"), ev("b"))
    process_batch(factory)
    index_batch(factory, Down(), sleep=lambda s: None)
    assert sum(len(p) for p in cluster.topics["streamsearch.dead-letter-events"]) == 2
    with factory() as s:
        assert keyword_search(s, caller("t1"), "pool") == []
        broker.backend()._consumers.clear()
        broker.reset(s, INDEXER, "normalised-events", 0)
        assert broker.lag(s, INDEXER, "normalised-events") == 2
    index_batch(factory, EMB)
    with factory() as s:
        assert len(keyword_search(s, caller("t1"), "pool")) == 2


def test_replay_only_supports_offset_zero(factory):
    with factory() as s, pytest.raises(ValueError):
        broker.reset(s, INDEXER, "normalised-events", 5)


def test_failed_delivery_aborts_before_the_database_commit(factory, cluster):
    cluster.fail_delivery = True
    with pytest.raises(RuntimeError, match="kafka delivery failed"):
        seed(factory, ev("a"))
    with factory() as s:
        from streamsearch.db import Document

        assert s.scalar(select(func.count()).select_from(Document)) == 0  # nothing committed without its event


def test_topic_counts_are_not_available_per_tenant(factory):
    with factory() as s:
        assert broker.topic_counts(s, "t1") is None

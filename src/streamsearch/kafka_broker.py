"""Kafka / Redpanda transport (confluent-kafka). Same interface as SqlBroker.

Design: messages are keyed by document id, so one document's events stay ordered inside a partition. Consumers use
manual offset commits after the database commit. NOT run against a real broker by its author: it is unit-tested
against an in-memory fake of the confluent-kafka API, so expect to debug the first run.
"""
import json
import logging
from dataclasses import dataclass
from types import SimpleNamespace

log = logging.getLogger(__name__)

TOPICS = ["raw-events", "normalised-events", "indexing-events", "deletion-events", "failed-events", "dead-letter-events"]
OFFSET_INVALID = -1001


@dataclass
class Message:
    topic: str
    key: str
    payload: dict
    offset: int
    partition: int = 0


def confluent_clients() -> SimpleNamespace:
    from confluent_kafka import OFFSET_BEGINNING, Consumer, Producer, TopicPartition
    from confluent_kafka.admin import AdminClient, NewTopic

    return SimpleNamespace(Producer=Producer, Consumer=Consumer, AdminClient=AdminClient, NewTopic=NewTopic,
                           TopicPartition=TopicPartition, OFFSET_BEGINNING=OFFSET_BEGINNING)


class KafkaBroker:
    def __init__(self, bootstrap: str, prefix: str = "streamsearch.", partitions: int = 3, replication: int = 1,
                 clients=None):
        self.bootstrap, self.prefix, self.partitions, self.replication = bootstrap, prefix, partitions, replication
        self.k = clients or confluent_clients()
        self.producer = self.k.Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True, "acks": "all",
                                         "linger.ms": 5})
        self._consumers: dict[tuple[str, str], object] = {}
        self._delivery_errors: list = []
        self._ensure_topics()

    def _t(self, topic: str) -> str:
        return self.prefix + topic

    def _ensure_topics(self) -> None:
        admin = self.k.AdminClient({"bootstrap.servers": self.bootstrap})
        futures = admin.create_topics([self.k.NewTopic(self._t(t), num_partitions=self.partitions,
                                                       replication_factor=self.replication) for t in TOPICS])
        for future in futures.values():
            try:
                future.result()
            except Exception as exc:  # an existing topic is the normal case on every start after the first
                if "EXISTS" not in str(exc).upper():
                    raise

    # ---- producing
    def _delivered(self, err, _msg) -> None:
        if err is not None:
            self._delivery_errors.append(err)

    def publish(self, session, topic: str, key: str, payload: dict) -> None:
        self.producer.produce(self._t(topic), key=key.encode(), value=json.dumps(payload).encode(),
                              on_delivery=self._delivered)
        self.producer.poll(0)

    def flush(self, timeout: float = 30.0) -> None:
        remaining = self.producer.flush(timeout)
        errors, self._delivery_errors = self._delivery_errors, []
        if remaining or errors:
            raise RuntimeError(f"kafka delivery failed: {remaining} unsent, errors={errors[:1]}")

    # ---- consuming
    def _consumer(self, group: str, topic: str):
        if (group, topic) not in self._consumers:
            consumer = self.k.Consumer({"bootstrap.servers": self.bootstrap, "group.id": self.prefix + group,
                                        "enable.auto.commit": False, "auto.offset.reset": "earliest"})
            consumer.subscribe([self._t(topic)])
            self._consumers[(group, topic)] = consumer
        return self._consumers[(group, topic)]

    def poll(self, session, group: str, topic: str, limit: int = 100) -> list[Message]:
        out = []
        for m in self._consumer(group, topic).consume(num_messages=limit, timeout=1.0):
            if m.error():
                log.warning("kafka consume error: %s", m.error())
                continue
            out.append(Message(topic, m.key().decode() if m.key() else "", json.loads(m.value()),
                               m.offset(), m.partition()))
        return out

    def commit(self, session, group: str, topic: str, message) -> None:
        pass  # offsets are committed after the database commit, in finalize

    def finalize(self, group: str, topic: str, message) -> None:
        tp = self.k.TopicPartition(self._t(topic), message.partition, message.offset + 1)
        self._consumer(group, topic).commit(offsets=[tp], asynchronous=False)

    def _partitions(self, consumer, topic: str) -> list[int]:
        return sorted(consumer.list_topics(self._t(topic), timeout=10).topics[self._t(topic)].partitions)

    def reset(self, session, group: str, topic: str, offset: int = 0) -> None:
        """Replay from the start. Stop the group's workers first: Kafka refuses offset commits from outside an active group."""
        if offset != 0:
            raise ValueError("with Kafka, --replay-from supports only 0 (offsets are per partition)")
        old = self._consumers.pop((group, topic), None)
        if old is not None:
            old.close()
        admin = self.k.Consumer({"bootstrap.servers": self.bootstrap, "group.id": self.prefix + group,
                                 "enable.auto.commit": False})
        try:
            offsets = []
            for p in self._partitions(admin, topic):
                low, _high = admin.get_watermark_offsets(self.k.TopicPartition(self._t(topic), p), timeout=10)
                offsets.append(self.k.TopicPartition(self._t(topic), p, low))
            admin.commit(offsets=offsets, asynchronous=False)
        finally:
            admin.close()

    def lag(self, session, group: str, topic: str) -> int:
        consumer = self._consumer(group, topic)
        tps = [self.k.TopicPartition(self._t(topic), p) for p in self._partitions(consumer, topic)]
        committed = {tp.partition: tp.offset for tp in consumer.committed(tps, timeout=10)}
        total = 0
        for tp in tps:
            low, high = consumer.get_watermark_offsets(tp, timeout=10)
            position = committed.get(tp.partition, OFFSET_INVALID)
            total += max(0, high - (low if position < 0 else max(position, low)))
        return total

    def topic_counts(self, session, tenant_id: str):
        return None  # Kafka cannot count by tenant without reading the log

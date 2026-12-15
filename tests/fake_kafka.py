"""In-memory stand-in for the parts of confluent-kafka that KafkaBroker uses.
It models partitions, keyed routing, consumer groups, committed offsets and per-consumer positions."""
import zlib
from types import SimpleNamespace

from confluent_kafka import OFFSET_BEGINNING, TopicPartition
from confluent_kafka.admin import NewTopic


class FakeCluster:
    def __init__(self):
        self.topics: dict[str, list[list[tuple]]] = {}  # topic -> partition -> [(key, value)]
        self.committed: dict[tuple, int] = {}  # (group, topic, partition) -> next offset
        self.fail_delivery = False


class FakeMessage:
    def __init__(self, topic, partition, offset, key, value):
        self._t, self._p, self._o, self._k, self._v = topic, partition, offset, key, value

    def error(self):
        return None

    def topic(self): return self._t
    def partition(self): return self._p
    def offset(self): return self._o
    def key(self): return self._k
    def value(self): return self._v


class FakeProducer:
    def __init__(self, cluster, _conf):
        self.cluster, self.pending = cluster, []

    def produce(self, topic, key=None, value=None, on_delivery=None):
        parts = self.cluster.topics[topic]
        self.pending.append((topic, zlib.crc32(key or b"") % len(parts), key, value, on_delivery))

    def poll(self, _timeout):
        return 0

    def flush(self, _timeout=None):
        for topic, partition, key, value, callback in self.pending:
            if self.cluster.fail_delivery:
                if callback:
                    callback("broker unavailable", None)
                continue
            log = self.cluster.topics[topic][partition]
            log.append((key, value))
            if callback:
                callback(None, FakeMessage(topic, partition, len(log) - 1, key, value))
        self.pending = []
        return 0


class FakeConsumer:
    def __init__(self, cluster, conf):
        self.cluster, self.group = cluster, conf["group.id"]
        self.topic, self.position, self.closed = None, {}, False

    def subscribe(self, topics):
        self.topic = topics[0]

    def _pos(self, partition):
        if partition not in self.position:
            self.position[partition] = self.cluster.committed.get((self.group, self.topic, partition), 0)
        return self.position[partition]

    def consume(self, num_messages=1, timeout=None):
        out = []
        for partition, log in enumerate(self.cluster.topics[self.topic]):
            while self._pos(partition) < len(log) and len(out) < num_messages:
                offset = self._pos(partition)
                out.append(FakeMessage(self.topic, partition, offset, *log[offset]))
                self.position[partition] = offset + 1
        return out

    def commit(self, offsets=None, asynchronous=True):
        for tp in offsets:
            self.cluster.committed[(self.group, tp.topic, tp.partition)] = tp.offset

    def committed(self, tps, timeout=None):
        return [TopicPartition(tp.topic, tp.partition, self.cluster.committed.get((self.group, tp.topic, tp.partition), -1001))
                for tp in tps]

    def get_watermark_offsets(self, tp, timeout=None, cached=False):
        return 0, len(self.cluster.topics[tp.topic][tp.partition])

    def list_topics(self, topic, timeout=None):
        partitions = {i: None for i in range(len(self.cluster.topics[topic]))}
        return SimpleNamespace(topics={topic: SimpleNamespace(partitions=partitions)})

    def close(self):
        self.closed = True


class FakeAdmin:
    def __init__(self, cluster, _conf):
        self.cluster = cluster

    def create_topics(self, new_topics):
        out = {}
        for nt in new_topics:
            future = SimpleNamespace()
            if nt.topic in self.cluster.topics:
                def result(topic=nt.topic):
                    raise RuntimeError(f"TOPIC_ALREADY_EXISTS {topic}")
            else:
                self.cluster.topics[nt.topic] = [[] for _ in range(nt.num_partitions)]

                def result():
                    return None
            future.result = result
            out[nt.topic] = future
        return out


def fake_clients(cluster: FakeCluster) -> SimpleNamespace:
    return SimpleNamespace(
        Producer=lambda conf: FakeProducer(cluster, conf), Consumer=lambda conf: FakeConsumer(cluster, conf),
        AdminClient=lambda conf: FakeAdmin(cluster, conf), NewTopic=NewTopic, TopicPartition=TopicPartition,
        OFFSET_BEGINNING=OFFSET_BEGINNING)

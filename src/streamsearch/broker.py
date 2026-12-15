"""Event transport. The workers and the API talk to this module only.

SqlBroker keeps topics in the database (default). KafkaBroker (kafka_broker.py) uses Kafka or Redpanda.
A worker handles one message like this:  flush -> commit -> session.commit -> finalize  (see `settle`).
  SQL:    the offset row is written inside the same transaction as the effects, so it is exactly-once.
  Kafka:  events are produced before the database commit and offsets are committed after it, so delivery is
          at-least-once. The consumers are idempotent (version checks), so a redelivery changes nothing.
"""
from sqlalchemy import func, select, text
from sqlalchemy.orm import Session

from streamsearch import config
from streamsearch.db import ConsumerOffset, EventLog, dialect

TENANT_OF_EVENT = {
    "sqlite": ("COALESCE(json_extract(payload, '$.tenant_id'), json_extract(payload, '$.raw.tenant_id'), "
               "json_extract(payload, '$.payload.tenant_id'))"),
    "postgresql": "COALESCE(payload->>'tenant_id', payload->'raw'->>'tenant_id', payload->'payload'->>'tenant_id')",
}


class SqlBroker:
    def publish(self, session: Session, topic: str, key: str, payload: dict) -> None:
        session.add(EventLog(topic=topic, key=key, payload=payload))

    def flush(self) -> None:
        pass

    def committed(self, session: Session, group: str, topic: str) -> int:
        row = session.get(ConsumerOffset, (group, topic))
        return row.offset if row else 0

    def poll(self, session: Session, group: str, topic: str, limit: int = 100) -> list[EventLog]:
        query = (select(EventLog).where(EventLog.topic == topic, EventLog.offset > self.committed(session, group, topic))
                 .order_by(EventLog.offset).limit(limit))
        return list(session.scalars(query))

    def commit(self, session: Session, group: str, topic: str, message) -> None:
        row = session.get(ConsumerOffset, (group, topic))
        if row:
            row.offset = message.offset
        else:
            session.add(ConsumerOffset(group=group, topic=topic, offset=message.offset))

    def finalize(self, group: str, topic: str, message) -> None:
        pass

    def reset(self, session: Session, group: str, topic: str, offset: int = 0) -> None:
        row = session.get(ConsumerOffset, (group, topic))
        if row:
            row.offset = offset
        else:
            session.add(ConsumerOffset(group=group, topic=topic, offset=offset))
        session.commit()

    def lag(self, session: Session, group: str, topic: str) -> int:
        query = select(func.count()).where(EventLog.topic == topic, EventLog.offset > self.committed(session, group, topic))
        return session.scalar(query) or 0

    def topic_counts(self, session: Session, tenant_id: str) -> dict[str, int]:
        rows = session.execute(
            text(f"SELECT topic, count(*) FROM event_log WHERE {TENANT_OF_EVENT[dialect(session)]} = :t GROUP BY topic"),
            {"t": tenant_id}).all()
        return dict(rows)


_backend = None


def backend():
    global _backend
    if _backend is None:
        if config.BROKER == "kafka":
            from streamsearch.kafka_broker import KafkaBroker

            _backend = KafkaBroker(config.KAFKA_BOOTSTRAP, config.KAFKA_PREFIX, config.KAFKA_PARTITIONS)
        else:
            _backend = SqlBroker()
    return _backend


def set_backend(new) -> None:
    global _backend
    _backend = new


def publish(session, topic, key, payload):
    return backend().publish(session, topic, key, payload)


def flush():
    return backend().flush()


def poll(session, group, topic, limit=100):
    return backend().poll(session, group, topic, limit)


def commit(session, group, topic, message):
    return backend().commit(session, group, topic, message)


def finalize(group, topic, message):
    return backend().finalize(group, topic, message)


def reset(session, group, topic, offset=0):
    return backend().reset(session, group, topic, offset)


def lag(session, group, topic):
    return backend().lag(session, group, topic)


def topic_counts(session, tenant_id):
    return backend().topic_counts(session, tenant_id)


def settle(session, group: str, topic: str, message) -> None:
    """Finish one message: produce pending events, record progress, commit the database, acknowledge."""
    flush()
    commit(session, group, topic, message)
    session.commit()
    finalize(group, topic, message)

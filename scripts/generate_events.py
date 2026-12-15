"""python scripts/generate_events.py 200 KEY_TENANT_A [KEY_TENANT_B ...]
Events carry no tenant_id: the server assigns it from each API key. Includes duplicates, shuffled order, invalid records."""
import random
import sys
import uuid
from datetime import datetime, timezone

import httpx

BASE = "http://localhost:8000/api/v1"
SOURCES = ["github", "stackexchange", "rss"]
TOPICS = ["PostgreSQL connection pool exhaustion", "Kafka consumer lag", "OpenSearch mapping error",
          "Redis eviction policy", "FastAPI async deadlock", "Docker build cache miss"]


def make_event(record: int, version: int) -> dict:
    topic = random.choice(TOPICS)
    return {
        "event_id": f"evt_{uuid.uuid4().hex[:10]}", "event_type": "document.updated",
        "source": random.choice(SOURCES), "source_record_id": f"rec_{record}",
        "occurred_at": datetime.now(timezone.utc).isoformat(), "version": version,
        "payload": {"title": topic, "content": f"Report {record} v{version}: {topic}.", "url": f"https://example.com/{record}"},
    }


def send(key: str, n: int) -> None:
    events = [make_event(i % 50, random.randint(1, 5)) for i in range(n)]
    events += random.sample(events, n // 10)  # duplicates
    events += [{"event_id": "bad", "version": 0} for _ in range(n // 30)]  # invalid
    random.shuffle(events)  # out-of-order delivery
    headers = {"Authorization": f"Bearer {key}"}
    with httpx.Client(timeout=60, headers=headers) as client:
        for i in range(0, len(events), 50):
            client.post(f"{BASE}/ingest/events", json=events[i : i + 50]).raise_for_status()
        print(client.get(f"{BASE}/ingest/status").json())


if __name__ == "__main__":
    count = int(sys.argv[1])
    for api_key in sys.argv[2:]:
        send(api_key, count)

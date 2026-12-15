"""Seed diverse synthetic records: python scripts/seed_data.py 20000 KEY [START]
Deterministic per record, so re-running is safe: finished records are ignored as duplicates.
Retries on server errors. Posts 200 events per request."""
import random
import sys
import time
from datetime import datetime, timedelta, timezone

import httpx

TECH = ["PostgreSQL", "Kafka", "Redis", "Docker", "Kubernetes", "FastAPI", "OpenSearch", "Nginx", "Python", "gRPC",
        "Terraform", "RabbitMQ", "MySQL", "MongoDB", "Celery", "Prometheus", "Grafana", "Spark", "Airflow", "Elasticsearch",
        "Redpanda", "SQLite", "Go runtime", "JVM", "Node.js", "React", "Linux kernel", "AWS Lambda", "S3", "GitHub Actions"]
PROBLEM = ["connection pool exhaustion", "consumer lag growing", "memory leak", "slow queries after upgrade", "deadlock under load",
           "certificate expiry", "timeout on startup", "disk pressure evictions", "high p99 latency", "crashloop after deploy",
           "rate limiting errors", "replication delay", "cache stampede", "failed migration", "race condition",
           "out of file descriptors", "dns resolution failures", "502 from upstream", "flaky integration test", "config drift"]
DETAIL = ["Reported after the latest release.", "Reproducible with ten concurrent clients.", "Workaround: restart the service.",
          "Started after enabling the new feature flag.", "Affects only the staging cluster.", "Logs show repeated retries.",
          "A patch is proposed in the linked pull request.", "Metrics show a steady climb over several hours.",
          "Users reported intermittent errors in the dashboard.", "Root cause appears to be a misconfigured limit.",
          "Seen on version two and three of the client library.", "Needs investigation by the platform team."]
SOURCES = ["github", "stackexchange", "rss", "wikimedia"]


def make(i: int) -> dict:
    rng = random.Random(i)
    tech, problem = rng.choice(TECH), rng.choice(PROBLEM)
    when = datetime(2026, 12, 12, tzinfo=timezone.utc) - timedelta(days=rng.random() * 90)
    return {"event_id": f"seed_{i}", "event_type": "document.created",
            "source": rng.choice(SOURCES), "source_record_id": f"seed_{i}", "version": 1,
            "occurred_at": when.isoformat(),
            "payload": {"title": f"{tech} {problem}", "content": f"{tech} shows {problem}. " + " ".join(rng.sample(DETAIL, 3)),
                        "url": f"https://example.com/seed/{i}"}}


def post(client: httpx.Client, batch: list[dict]) -> None:
    for attempt in range(6):
        try:
            client.post("http://localhost:8000/api/v1/ingest/events", json=batch).raise_for_status()
            return
        except httpx.HTTPError as exc:
            wait = 2**attempt
            print(f"retrying in {wait}s: {exc}", flush=True)
            time.sleep(wait)
    raise SystemExit("giving up; run the same command again, it resumes safely")


if __name__ == "__main__":
    total, key = int(sys.argv[1]), sys.argv[2]
    first = int(sys.argv[3]) if len(sys.argv) > 3 else 0
    with httpx.Client(timeout=120, headers={"Authorization": f"Bearer {key}"}) as client:
        for start in range(first, total, 200):
            post(client, [make(i) for i in range(start, min(start + 200, total))])
            if start % 2000 == 0:
                print(f"posted {start}/{total}", flush=True)
    print("done. check lag: curl -s -H 'Authorization: Bearer KEY' localhost:8000/api/v1/ops/summary")

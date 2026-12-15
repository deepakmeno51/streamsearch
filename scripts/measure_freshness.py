"""Event-to-searchable latency, plus a live update demonstration.
python scripts/measure_freshness.py --key KEY --n 20
Needs the API, processor and indexer running. Adds a few small marker documents to the tenant."""
import argparse
import os
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path

from streamsearch.sdk import StreamSearch

parser = argparse.ArgumentParser()
parser.add_argument("--key", default=os.getenv("STREAMSEARCH_API_KEY"))
parser.add_argument("--url", default=os.getenv("STREAMSEARCH_URL", "http://localhost:8000"))
parser.add_argument("--n", type=int, default=20)
args = parser.parse_args()
client = StreamSearch(args.key, args.url)
RUN = int(time.time()) % 1_000_000


def post(record: str, version: int, title: str, content: str) -> None:
    client.ingest_events([{
        "event_id": f"fresh_{RUN}_{record}_{version}", "event_type": "document.updated", "source": "github",
        "source_record_id": f"fresh_{RUN}_{record}", "version": version,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "payload": {"title": title, "content": content, "url": f"https://example.com/fresh/{RUN}/{record}"}}])


def titles(token: str) -> list[str]:
    return [r.title for r in client.search(token, retrieval_mode="keyword", top_k=5)]


def wait_until(token: str, present: bool = True, timeout: float = 60) -> float:
    started = time.perf_counter()
    while time.perf_counter() - started < timeout:
        if bool(titles(token)) == present:
            return time.perf_counter() - started
        time.sleep(0.1)
    raise SystemExit(f"timed out waiting for {token}")


print("Live update demonstration")
alpha, omega = f"alpha{RUN}", f"omega{RUN}"
post("demo", 1, f"Freshness demo {alpha}", "first version of the record")
print(f"  v1 searchable after {wait_until(alpha):.2f}s: {titles(alpha)}")
post("demo", 2, f"Freshness demo {omega}", "second version of the record")
print(f"  v2 searchable after {wait_until(omega):.2f}s: {titles(omega)}")
print(f"  v1 text gone after {wait_until(alpha, present=False):.2f}s: {titles(alpha)}")

print(f"\nMeasuring {args.n} new documents, one at a time")
latencies = []
for i in range(args.n):
    token = f"probe{RUN}x{i}"
    started = time.perf_counter()
    post(f"probe{i}", 1, f"Freshness probe {token}", "timing probe")
    wait_until(token)
    latencies.append(time.perf_counter() - started)
    time.sleep(0.5)
latencies.sort()
p50, p95 = statistics.median(latencies), latencies[min(len(latencies) - 1, int(len(latencies) * 0.95))]
verdict = "meets" if p95 < 10 else "misses"
report = (f"| samples | p50 s | p95 s | max s | spec target |\n|---:|---:|---:|---:|---|\n"
          f"| {len(latencies)} | {p50:.2f} | {p95:.2f} | {latencies[-1]:.2f} | p95 under 10 s ({verdict}) |\n")
print("\n" + report)
Path("benchmarks/results").mkdir(parents=True, exist_ok=True)
Path("benchmarks/results/freshness.md").write_text(report)

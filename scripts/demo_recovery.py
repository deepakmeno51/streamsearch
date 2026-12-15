"""Failure-recovery demo against a running stack (API, processor and indexer terminals open).
python scripts/demo_recovery.py --key KEY
Posts marker documents, asks you to stop and restart the indexer, replays events, and checks nothing is lost or duplicated.
Use a demo tenant (not the one you evaluate on): it adds 80 small documents."""
import argparse
import os
import sys
import time
from datetime import datetime, timezone

import httpx

parser = argparse.ArgumentParser()
parser.add_argument("--key", default=os.getenv("STREAMSEARCH_API_KEY"))
parser.add_argument("--url", default=os.getenv("STREAMSEARCH_URL", "http://localhost:8000"))
parser.add_argument("--auto", action="store_true", help="skip the manual pauses (used by automated smoke tests)")
args = parser.parse_args()

http = httpx.Client(base_url=f"{args.url}/api/v1", timeout=60, headers={"Authorization": f"Bearer {args.key}"})
RUN = str(int(time.time()) % 1_000_000)
results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append((name, ok, detail))
    print(f"  [{'PASS' if ok else 'FAIL'}] {name} {detail}")


def summary() -> dict:
    return http.get("/ingest/status").json()


def post(label: str, count: int, offset: int = 0) -> list[str]:
    events = [{"event_id": f"recovery_{RUN}_{label}_{i}", "event_type": "document.created", "source": "github",
               "source_record_id": f"recovery_{RUN}_{label}_{i}", "version": 1,
               "occurred_at": datetime.now(timezone.utc).isoformat(),
               "payload": {"title": f"Recovery demo {label} {i}", "content": f"recoverymarker{RUN}{label} item {i}",
                           "url": f"https://example.com/recovery/{RUN}/{label}/{i}"}} for i in range(offset, offset + count)]
    return [r["status"] for r in http.post("/ingest/events", json=events).json()["results"]]


def found(label: str) -> list[str]:
    body = {"query": f"recoverymarker{RUN}{label}", "top_k": 50}
    return [r["document_id"] for r in http.post("/search/keyword", json=body).json()["results"]]


def wait_idle(timeout: int = 900) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        lag = summary()["consumer_lag"]
        if lag["processor"] == 0 and lag["indexer"] == 0:
            return True
        time.sleep(2)
    return False


def pause(message: str) -> None:
    print(f"\n>>> {message}")
    if not args.auto:
        input("    press Enter when done ")


start = summary()
base_searchable, base_docs = start["searchable_documents"], start["documents"].get("active", 0)
print(f"run {RUN}: tenant has {base_docs} documents, {base_searchable} searchable")

print("\n1. Healthy pipeline")
post("A", 40)
check("pipeline catches up", wait_idle())
check("batch A is searchable", len(found("A")) == 40, f"({len(found('A'))}/40)")

pause("Stop the INDEXER now (Ctrl+C in its terminal).")

print("\n2. Indexer down, ingestion continues")
statuses = post("B", 40) + post("A", 10)  # 40 new documents plus 10 duplicate deliveries of batch A
check("API keeps accepting events", statuses[:40].count("accepted") == 40, f"({statuses[:40].count('accepted')}/40)")
check("duplicate deliveries are ignored", statuses[40:].count("ignored") == 10, f"({statuses[40:].count('ignored')}/10)")
time.sleep(4)
check("backlog builds while the indexer is down", summary()["consumer_lag"]["indexer"] >= 40)
check("already indexed data still searchable", len(found("A")) == 40)
check("new data is not yet searchable", len(found("B")) == 0)

pause("Start the INDEXER again: python -m streamsearch.workers.indexer")

print("\n3. Recovery")
check("indexer catches up", wait_idle())
ids = found("B")
check("batch B searchable after recovery", len(ids) == 40, f"({len(ids)}/40)")
check("no duplicate documents", len(set(ids)) == len(ids) and len(set(found("A"))) == 40)
after = summary()
check("searchable count grew by exactly 80", after["searchable_documents"] == base_searchable + 80,
      f"({after['searchable_documents'] - base_searchable})")

pause("Replay: stop the INDEXER, then run  python -m streamsearch.workers.indexer --replay-from 0  and wait about a minute.")

print("\n4. Replay from offset 0")
check("replay finishes", wait_idle())
replayed = summary()
check("replay created no duplicates", replayed["searchable_documents"] == after["searchable_documents"]
      and len(found("A")) == 40 and len(found("B")) == 40)

failed = [r for r in results if not r[1]]
print(f"\n{len(results) - len(failed)}/{len(results)} checks passed")
sys.exit(1 if failed else 0)

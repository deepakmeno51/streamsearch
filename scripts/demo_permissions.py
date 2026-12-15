"""Tenant isolation and permission revocation, end to end. Run from the project folder with the stack running:
python scripts/demo_permissions.py
Creates two throwaway tenants directly in the database, then drives everything else through the API."""
import os
import sys
import time

import httpx

from streamsearch import config
from streamsearch.db import make_session_factory
from streamsearch.security import create_tenant

URL = os.getenv("STREAMSEARCH_URL", "http://localhost:8000")
RUN = int(time.time()) % 1_000_000
TOKEN = f"roadmap{RUN}"
results: list[bool] = []


def check(name: str, ok: bool) -> None:
    results.append(ok)
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}")


def client(key: str) -> httpx.Client:
    return httpx.Client(base_url=f"{URL}/api/v1", timeout=60, headers={"Authorization": f"Bearer {key}"})


with make_session_factory(config.DATABASE_URL)() as session:
    _, key_a, _ = create_tenant(session, f"demo_a_{RUN}", "Demo A", f"a{RUN}@demo.test")
    _, key_b, _ = create_tenant(session, f"demo_b_{RUN}", "Demo B", f"b{RUN}@demo.test")
a, b = client(key_a), client(key_b)


def post(c: httpx.Client, title: str) -> None:
    c.post("/ingest/events", json=[{
        "event_id": f"perm_{RUN}_{title[:3]}", "event_type": "document.created", "source": "github",
        "source_record_id": f"perm_{RUN}_{title[:3]}", "version": 1, "occurred_at": "2026-12-13T10:00:00Z",
        "payload": {"title": title, "content": f"private notes {TOKEN}", "url": f"https://example.com/{title[:3]}/{RUN}"}}])


def search(c: httpx.Client) -> list[dict]:
    return c.post("/search/keyword", json={"query": TOKEN}).json()["results"]


def wait_for(c: httpx.Client, want: int, timeout: int = 120) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline and len(search(c)) != want:
        time.sleep(0.5)


print("1. Two tenants, one private record each (same search word in both)")
post(a, f"Alpha confidential {TOKEN}")
post(b, f"Bravo memo {TOKEN}")
wait_for(a, 1), wait_for(b, 1)
mine_a, mine_b = search(a), search(b)
check("A sees only its own record", [r["title"].startswith("Alpha") for r in mine_a] == [True])
check("B sees only its own record", [r["title"].startswith("Bravo") for r in mine_b] == [True])

print("2. Cross-tenant attempts")
doc_a = mine_a[0]["document_id"]
check("B cannot read A's document (404)", b.get(f"/documents/{doc_a}").status_code == 404)
check("B cannot grant itself access (404)", b.post("/permissions", json={"document_id": doc_a, "principal": f"tenant:demo_b_{RUN}"}).status_code == 404)

print("3. Revocation inside a tenant")
viewer = a.post("/users", json={"email": f"viewer{RUN}@demo.test", "role": "viewer"}).json()
v = client(viewer["api_key"])
check("viewer can read tenant-wide documents", len(search(v)) == 1)
perms = a.get(f"/documents/{doc_a}/permissions").json()
a.delete(f"/permissions/{perms[0]['id']}")
check("after restricting the document the viewer loses access immediately", search(v) == [])
grant = a.post("/permissions", json={"document_id": doc_a, "principal": f"user:{viewer['user_id']}"}).json()
check("explicit grant restores access", len(search(v)) == 1)
a.delete(f"/permissions/{grant['id']}")
check("revoking the grant removes access again", search(v) == [])

print(f"\n{sum(results)}/{len(results)} checks passed")
sys.exit(0 if all(results) else 1)

import hashlib
from types import SimpleNamespace

import pytest
from helpers import api, pipeline, provision
from sqlalchemy import select

from streamsearch.api.main import create_app
from streamsearch.db import ApiKey, make_session_factory
from streamsearch.embeddings import HashEmbedder


@pytest.fixture
def world(tmp_path):
    url = f"sqlite:///{tmp_path}/sec.db"
    return SimpleNamespace(url=url, app=create_app(url, embedder=HashEmbedder(), rate_limit_per_min=0))


def doc(rid="d1", title="Secret pool plan", **extra):
    return {"event_id": rid, "event_type": "document.updated", "source": "github", "source_record_id": rid,
            "occurred_at": "2026-12-11T10:00:00Z", "version": 1,
            "payload": {"title": title, "content": "pool details"}, **extra}


def seed(world, key, *events):
    results = api(world.app, key).post("/api/v1/ingest/events", json=list(events)).json()["results"]
    pipeline(world.url)
    return results


def search(client, q="pool"):
    return client.post("/api/v1/search", json={"query": q}).json()["results"]


def doc_id(world, key):
    return search(api(world.app, key))[0]["document_id"]


def test_requires_valid_key(world):
    provision(world.url, "t1")
    assert api(world.app).post("/api/v1/search", json={"query": "x"}).status_code == 401
    assert api(world.app, "ss_deadbeef_nope").post("/api/v1/search", json={"query": "x"}).status_code == 401


def test_revoked_key_stops_working(world):
    _, owner, _ = provision(world.url, "t1")
    _, viewer, viewer_key_id = provision(world.url, "t1", "viewer")
    assert api(world.app, viewer).post("/api/v1/search", json={"query": "x"}).status_code == 200
    assert api(world.app, owner).delete(f"/api/v1/keys/{viewer_key_id}").status_code == 200
    assert api(world.app, viewer).post("/api/v1/search", json={"query": "x"}).status_code == 401


def test_role_matrix(world):
    _, owner, _ = provision(world.url, "t1")
    _, viewer, _ = provision(world.url, "t1", "viewer")
    _, editor, _ = provision(world.url, "t1", "editor")
    _, admin, _ = provision(world.url, "t1", "admin")
    ingest = lambda k: api(world.app, k).post("/api/v1/ingest/events", json=[doc()]).status_code
    assert ingest(viewer) == 403 and ingest(editor) == 200
    assert api(world.app, viewer).post("/api/v1/search", json={"query": "x"}).status_code == 200
    assert api(world.app, viewer).post("/api/v1/permissions", json={"document_id": "x", "principal": "tenant:t1"}).status_code == 403
    assert api(world.app, admin).post("/api/v1/users", json={"email": "o@x.test", "role": "owner"}).status_code == 403
    assert api(world.app, owner).post("/api/v1/users", json={"email": "o@x.test", "role": "owner"}).status_code == 201


def test_cross_tenant_isolation(world):
    _, t1, _ = provision(world.url, "t1")
    _, t2, _ = provision(world.url, "t2")
    seed(world, t1, doc())
    assert search(api(world.app, t2)) == []
    did = doc_id(world, t1)
    assert api(world.app, t2).get(f"/api/v1/documents/{did}").status_code == 404
    assert api(world.app, t1).get(f"/api/v1/documents/{did}").status_code == 200
    assert api(world.app, t2).get(f"/api/v1/documents/{did}/permissions").status_code in (403, 404)


def test_ingest_rejects_foreign_tenant_event(world):
    _, t1, _ = provision(world.url, "t1")
    result = seed(world, t1, doc(tenant_id="t2"))[0]
    assert result["status"] == "rejected" and result["reason"] == "tenant_mismatch"


def test_restrict_grant_and_revoke_take_effect_immediately(world):
    _, owner, _ = provision(world.url, "t1")
    viewer_id, viewer, _ = provision(world.url, "t1", "viewer")
    seed(world, owner, doc())
    did = doc_id(world, owner)
    admin = api(world.app, owner)
    perms = admin.get(f"/api/v1/documents/{did}/permissions").json()
    assert [p["principal"] for p in perms] == ["tenant:t1"]
    assert len(search(api(world.app, viewer))) == 1

    admin.delete(f"/api/v1/permissions/{perms[0]['id']}")  # restrict: drop the tenant-wide row
    assert search(api(world.app, viewer)) == []
    assert api(world.app, viewer).get(f"/api/v1/documents/{did}").status_code == 404

    grant = admin.post("/api/v1/permissions", json={"document_id": did, "principal": f"user:{viewer_id}"}).json()
    assert len(search(api(world.app, viewer))) == 1
    assert api(world.app, viewer).get(f"/api/v1/documents/{did}").status_code == 200

    admin.delete(f"/api/v1/permissions/{grant['id']}")  # revoke
    assert search(api(world.app, viewer)) == []


def test_group_grant(world):
    _, owner, _ = provision(world.url, "t1")
    viewer_id, viewer, _ = provision(world.url, "t1", "viewer")
    seed(world, owner, doc())
    did = doc_id(world, owner)
    admin = api(world.app, owner)
    admin.delete(f"/api/v1/permissions/{admin.get(f'/api/v1/documents/{did}/permissions').json()[0]['id']}")
    admin.post("/api/v1/permissions", json={"document_id": did, "principal": "group:eng"})
    assert search(api(world.app, viewer)) == []
    admin.post("/api/v1/groups/eng/members", json={"user_id": viewer_id})
    assert len(search(api(world.app, viewer))) == 1


def test_principal_and_document_validation(world):
    _, t1, _ = provision(world.url, "t1")
    _, t2, _ = provision(world.url, "t2")
    seed(world, t1, doc())
    did = doc_id(world, t1)
    assert api(world.app, t1).post("/api/v1/permissions", json={"document_id": did, "principal": "tenant:t2"}).status_code == 400
    assert api(world.app, t1).post("/api/v1/permissions", json={"document_id": did, "principal": "user:nobody"}).status_code == 400
    assert api(world.app, t2).post("/api/v1/permissions", json={"document_id": did, "principal": "tenant:t2"}).status_code == 404


def test_rate_limit(tmp_path):
    url = f"sqlite:///{tmp_path}/rl.db"
    app = create_app(url, embedder=HashEmbedder(), rate_limit_per_min=3)
    client = api(app, provision(url, "t1")[1])
    codes = [client.get("/api/v1/sources").status_code for _ in range(4)]
    assert codes == [200, 200, 200, 429]


def test_keys_are_stored_hashed(world):
    _, key, _ = provision(world.url, "t1")
    with make_session_factory(world.url)() as s:
        row = s.scalars(select(ApiKey)).first()
    assert row.key_hash == hashlib.sha256(key.encode()).hexdigest()
    assert key not in (row.key_hash, row.key_prefix, row.name)


def test_audit_trail_records_actions_without_query_text(world):
    _, owner, _ = provision(world.url, "t1")
    seed(world, owner, doc())
    admin = api(world.app, owner)
    admin.post("/api/v1/search", json={"query": "pool"})
    did = doc_id(world, owner)
    pid = admin.get(f"/api/v1/documents/{did}/permissions").json()[0]["id"]
    admin.delete(f"/api/v1/permissions/{pid}")
    log = admin.get("/api/v1/audit").json()
    assert {"search", "permission.revoke", "ingest.events"} <= {e["action"] for e in log}
    assert all("pool" not in str(e["meta"]) for e in log if e["action"] == "search")

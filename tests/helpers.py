from fastapi.testclient import TestClient

from streamsearch.db import Tenant, make_session_factory
from streamsearch.embeddings import HashEmbedder
from streamsearch.security import Caller, create_member, create_tenant
from streamsearch.workers.indexer import index_batch
from streamsearch.workers.processor import process_batch

EMB = HashEmbedder()


def provision(url: str, tenant_id: str, role: str = "owner", email: str | None = None):
    """Returns (user_id, api_key, key_id). Creates the tenant (with its owner) on first use."""
    with make_session_factory(url)() as s:
        if s.get(Tenant, tenant_id) is None:
            owner = create_tenant(s, tenant_id, tenant_id, f"owner@{tenant_id}.test")
            if role == "owner":
                return owner
        return create_member(s, tenant_id, email or f"{role}@{tenant_id}.test", role)


def api(app, key: str | None = None) -> TestClient:
    return TestClient(app, headers={"Authorization": f"Bearer {key}"} if key else {})


def pipeline(url: str, embedder=EMB) -> None:
    factory = make_session_factory(url)
    process_batch(factory)
    index_batch(factory, embedder)


def caller(tenant: str = "t1", user: str = "u1") -> Caller:
    return Caller(tenant, user, "viewer", (f"tenant:{tenant}", f"user:{user}"))

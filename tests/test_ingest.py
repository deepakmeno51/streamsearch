import pytest
from helpers import api, provision

from streamsearch.api.main import create_app


@pytest.fixture
def world(tmp_path):
    url = f"sqlite:///{tmp_path}/t.db"
    return url, create_app(url, rate_limit_per_min=0)


@pytest.fixture
def client(world):
    url, app = world
    return api(app, provision(url, "t1")[1])


def ev(version=1, kind="document.updated", **over):
    base = {
        "event_id": f"e{version}", "event_type": kind, "source": "github",
        "source_record_id": "issue_1", "occurred_at": "2026-12-11T10:00:00Z", "version": version,
        "payload": {"title": "Pool exhausted", "content": "details"},
    }
    return {**base, **over}


def post(client, *events):
    return client.post("/api/v1/ingest/events", json=list(events)).json()["results"]


def status(client):
    return client.get("/api/v1/ingest/status").json()


def test_accepts_valid_event(client):
    assert post(client, ev())[0]["status"] == "accepted"


def test_duplicate_is_ignored(client):
    post(client, ev())
    assert post(client, ev())[0]["status"] == "ignored"
    assert status(client)["topics"]["raw-events"] == 1


def test_stale_version_is_ignored(client):
    post(client, ev(version=3))
    assert post(client, ev(version=2))[0]["status"] == "ignored"


def test_invalid_event_goes_to_failed_topic(client):
    assert post(client, {"event_id": "x", "version": 0})[0]["status"] == "rejected"
    assert status(client)["topics"]["failed-events"] == 1


def test_delete_marks_document_deleted(client):
    post(client, ev(version=1))
    post(client, ev(version=2, kind="document.deleted", payload=None))
    assert status(client)["documents"] == {"deleted": 1}


def test_tenants_do_not_collide(world):
    url, app = world
    a, b = api(app, provision(url, "t1")[1]), api(app, provision(url, "t2")[1])
    assert post(a, ev())[0]["status"] == "accepted"
    assert post(b, ev())[0]["status"] == "accepted"
    assert status(a)["documents"] == {"active": 1} and status(b)["documents"] == {"active": 1}
    assert status(a)["topics"]["raw-events"] == 1


def test_register_sources_is_tenant_scoped(world):
    url, app = world
    a, b = api(app, provision(url, "t1")[1]), api(app, provision(url, "t2")[1])
    for name in ("x", "y"):
        a.post("/api/v1/sources", json={"source_type": "rss", "source_name": name})
    assert len(a.get("/api/v1/sources").json()) == 2
    assert b.get("/api/v1/sources").json() == []

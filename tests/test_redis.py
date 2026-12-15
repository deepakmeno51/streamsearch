"""Redis cache and rate limiter against fakeredis and, when a redis-server binary exists, a real server."""
import shutil
import socket
import subprocess
import time

import pytest
from helpers import EMB, api, pipeline, provision

redis = pytest.importorskip("redis")

from streamsearch.api.main import create_app  # noqa: E402
from streamsearch.redis_backend import RedisQueryCache, RedisRateLimiter  # noqa: E402
from streamsearch.security import RateLimited  # noqa: E402


@pytest.fixture(scope="module")
def real_redis():
    if not shutil.which("redis-server"):
        pytest.skip("redis-server not installed")
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    proc = subprocess.Popen(["redis-server", "--port", str(port), "--save", "", "--appendonly", "no"],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    client = redis.Redis(port=port)
    for _ in range(50):
        try:
            client.ping()
            break
        except redis.ConnectionError:
            time.sleep(0.1)
    yield client
    proc.terminate()


@pytest.fixture(params=["fake", "real"])
def client(request):
    if request.param == "fake":
        fakeredis = pytest.importorskip("fakeredis")
        c = fakeredis.FakeRedis()
    else:
        c = request.getfixturevalue("real_redis")
    c.flushall()
    return c


KEY = ("t1", "scope", "pool", "hybrid", 10, "{}", False, 0.0, 3)
PAYLOAD = {"results": [{"document_id": "d", "title": "Pool", "score": 0.5, "signals": {"rrf": 0.03}}],
           "degraded": [], "total": 1}


def test_cache_round_trip_and_stats(client):
    cache = RedisQueryCache(client, ttl_seconds=60)
    assert cache.get(KEY) is None
    cache.put(KEY, PAYLOAD)
    assert cache.get(KEY) == PAYLOAD
    assert cache.get(KEY[:-1] + (4,)) is None  # a new tenant generation is a different key
    stats = cache.stats()
    assert (stats["hits"], stats["misses"], stats["entries"], stats["hit_rate"]) == (1, 2, 1, 0.333)


def test_cache_entries_expire(client):
    cache = RedisQueryCache(client, ttl_seconds=0.2)
    cache.put(KEY, PAYLOAD)
    assert cache.get(KEY) == PAYLOAD
    time.sleep(0.35)
    assert cache.get(KEY) is None


def test_zero_ttl_disables_the_cache(client):
    cache = RedisQueryCache(client, ttl_seconds=0)
    cache.put(KEY, PAYLOAD)
    assert cache.get(KEY) is None


def test_rate_limiter_blocks_then_recovers(client, monkeypatch):
    limiter = RedisRateLimiter(client, per_minute=3)
    for _ in range(3):
        limiter.check(7)
    with pytest.raises(RateLimited):
        limiter.check(7)
    limiter.check(8)  # other keys are unaffected
    later = time.time() + 61
    monkeypatch.setattr("streamsearch.redis_backend.time.time", lambda: later)
    limiter.check(7)  # the window has slid past the old requests


def test_rate_limiter_fails_open_when_redis_is_down():
    dead = redis.Redis(port=1, socket_connect_timeout=0.2)
    RedisRateLimiter(dead, per_minute=1).check(1)
    RedisRateLimiter(dead, per_minute=1).check(1)  # would be blocked if it were counting


def test_api_uses_redis_for_cache_and_limits(client, tmp_path):
    url = f"sqlite:///{tmp_path}/r.db"
    app = create_app(url, embedder=EMB, cache=RedisQueryCache(client, 60), limiter=RedisRateLimiter(client, 4))
    c = api(app, provision(url, "t1")[1])
    c.post("/api/v1/ingest/events", json=[{
        "event_id": "a", "event_type": "document.updated", "source": "github", "source_record_id": "a", "version": 1,
        "occurred_at": "2026-12-11T10:00:00Z", "payload": {"title": "Pool exhaustion", "content": "pool"}}])  # request 1
    pipeline(url)
    first = c.post("/api/v1/search", json={"query": "pool"}).json()  # request 2
    second = c.post("/api/v1/search", json={"query": "pool"}).json()  # request 3
    assert first["metadata"]["cache_hit"] is False and second["metadata"]["cache_hit"] is True
    assert second["results"] == first["results"]
    assert c.get("/api/v1/sources").status_code == 200  # request 4
    assert c.get("/api/v1/sources").status_code == 429  # request 5 exceeds 4 per minute


def test_search_still_works_when_the_cache_server_is_down(tmp_path):
    dead = redis.Redis(port=1, socket_connect_timeout=0.2)
    url = f"sqlite:///{tmp_path}/d.db"
    app = create_app(url, embedder=EMB, cache=RedisQueryCache(dead, 60), limiter=RedisRateLimiter(dead, 100))
    c = api(app, provision(url, "t1")[1])
    c.post("/api/v1/ingest/events", json=[{
        "event_id": "a", "event_type": "document.updated", "source": "github", "source_record_id": "a", "version": 1,
        "occurred_at": "2026-12-11T10:00:00Z", "payload": {"title": "Pool exhaustion", "content": "pool"}}])
    pipeline(url)
    response = c.post("/api/v1/search", json={"query": "pool"})
    assert response.status_code == 200 and len(response.json()["results"]) == 1

"""Redis versions of the query cache and the rate limiter, shared by every API process.
Cache keys already carry the tenant, the caller's permission scope and the tenant's data generation, so entries
die by themselves when documents or permissions change; Redis only adds sharing and TTL."""
import hashlib
import json
import logging
import time
import uuid

from streamsearch.security import RateLimited

log = logging.getLogger(__name__)


class RedisQueryCache:
    def __init__(self, client, ttl_seconds: float, prefix: str = "ss:cache:"):
        self.client, self.ttl, self.prefix = client, ttl_seconds, prefix

    def _key(self, key) -> str:
        return self.prefix + "e:" + hashlib.sha256(repr(key).encode()).hexdigest()

    def get(self, key):
        raw = self.client.get(self._key(key))
        self.client.incr(self.prefix + ("misses" if raw is None else "hits"))
        return None if raw is None else json.loads(raw)

    def put(self, key, value) -> None:
        if self.ttl > 0:
            self.client.set(self._key(key), json.dumps(value), px=max(1, int(self.ttl * 1000)))

    def stats(self) -> dict:
        hits = int(self.client.get(self.prefix + "hits") or 0)
        misses = int(self.client.get(self.prefix + "misses") or 0)
        entries = sum(1 for _ in self.client.scan_iter(match=self.prefix + "e:*", count=500))
        total = hits + misses
        return {"entries": entries, "hits": hits, "misses": misses, "hit_rate": round(hits / total, 3) if total else None}


class RedisRateLimiter:
    """Sliding one-minute window per key in a sorted set. If Redis is down the limiter lets requests through."""

    def __init__(self, client, per_minute: int, prefix: str = "ss:rl:"):
        self.client, self.per_minute, self.prefix = client, per_minute, prefix

    def check(self, key_id: int) -> None:
        if not self.per_minute:
            return
        now, key, member = time.time(), f"{self.prefix}{key_id}", f"{time.time()}:{uuid.uuid4().hex[:8]}"
        try:
            pipe = self.client.pipeline()
            pipe.zremrangebyscore(key, 0, now - 60)
            pipe.zadd(key, {member: now})
            pipe.zcard(key)
            pipe.expire(key, 61)
            count = pipe.execute()[2]
            if count > self.per_minute:
                self.client.zrem(key, member)
                raise RateLimited
        except RateLimited:
            raise
        except Exception as exc:  # redis.RedisError and connection problems
            log.warning("rate limiter unavailable, allowing request: %s", exc)

"""Chooses the cache and rate limiter implementations from configuration."""
from streamsearch import config
from streamsearch.cache import QueryCache
from streamsearch.security import RateLimiter


def _redis():
    import redis

    return redis.Redis.from_url(config.REDIS_URL, socket_timeout=0.5, socket_connect_timeout=0.5)


def build_cache(ttl: float):
    if config.CACHE_BACKEND == "redis":
        from streamsearch.redis_backend import RedisQueryCache

        return RedisQueryCache(_redis(), ttl)
    return QueryCache(ttl)


def build_limiter(per_minute: int):
    if config.CACHE_BACKEND == "redis":
        from streamsearch.redis_backend import RedisRateLimiter

        return RedisRateLimiter(_redis(), per_minute)
    return RateLimiter(per_minute)

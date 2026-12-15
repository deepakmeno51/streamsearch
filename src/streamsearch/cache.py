import copy
import threading
import time
from collections import OrderedDict

from sqlalchemy import text


class QueryCache:
    """In-process LRU with TTL. Keys carry tenant, permission scope and a data generation,
    so entries are never shared across permission scopes and die when the tenant's data changes."""

    def __init__(self, ttl_seconds: float, max_entries: int = 2000, clock=time.monotonic):
        self.ttl, self.max_entries, self.clock = ttl_seconds, max_entries, clock
        self._data: OrderedDict = OrderedDict()
        self._lock = threading.Lock()
        self.hits = self.misses = 0

    def get(self, key):
        with self._lock:
            item = self._data.get(key)
            if item is None or self.clock() - item[0] > self.ttl:
                self._data.pop(key, None)
                self.misses += 1
                return None
            self._data.move_to_end(key)
            self.hits += 1
            return copy.deepcopy(item[1])

    def put(self, key, value) -> None:
        if self.ttl <= 0:
            return
        with self._lock:
            self._data[key] = (self.clock(), copy.deepcopy(value))
            self._data.move_to_end(key)
            while len(self._data) > self.max_entries:
                self._data.popitem(last=False)

    def stats(self) -> dict:
        total = self.hits + self.misses
        return {"entries": len(self._data), "hits": self.hits, "misses": self.misses,
                "hit_rate": round(self.hits / total, 3) if total else None}


def get_generation(session, tenant_id: str) -> int:
    value = session.execute(text("SELECT value FROM tenant_generations WHERE tenant_id = :t"), {"t": tenant_id}).scalar()
    return value or 0


def bump_generation(session, tenant_id: str) -> None:
    session.execute(text("INSERT INTO tenant_generations(tenant_id, value) VALUES (:t, 1) "
                         "ON CONFLICT(tenant_id) DO UPDATE SET value = tenant_generations.value + 1"), {"t": tenant_id})

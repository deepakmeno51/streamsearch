"""Load profile. Queries follow a Zipf-like distribution so popular queries repeat (cache hits).
  STREAMSEARCH_API_KEY=ss_... locust -f benchmarks/locustfile.py --headless -u 100 -r 10 -t 2m \
      --host http://localhost:8000 --csv benchmarks/results/u100_cache_on
Start the API with RATE_LIMIT_PER_MIN=0, and CACHE_TTL_SECONDS=0 for the cache-off run."""
import os
import random

from locust import HttpUser, between, task

random.seed(int(os.getenv("SEED", "7")))
QUERIES = [
    "PostgreSQL connection pool exhaustion", "kafka consumer lag", "redis eviction policy", "docker build cache miss",
    "fastapi async deadlock", "opensearch mapping error", "slow query index scan", "oom killed container",
    "tls certificate expired", "kubernetes pod crashloop", "memory leak python worker", "database running out of connections",
    "request timeout upstream", "disk full on node", "race condition in queue consumer", "rate limit 429 errors",
    "schema migration failed", "cache stampede", "deadlock detected transaction", "high p99 latency after deploy",
    "nginx 502 bad gateway", "replication lag replica", "git merge conflict release branch", "ci pipeline flaky tests",
    "dns resolution failure", "connection reset by peer", "out of file descriptors", "vacuum bloat table",
    "token expired auth failure", "websocket disconnects",
]
WEIGHTS = [1 / (i + 1) for i in range(len(QUERIES))]
KEY = os.environ["STREAMSEARCH_API_KEY"]


class SearchUser(HttpUser):
    wait_time = between(0.05, 0.3)

    def on_start(self):
        self.client.headers["Authorization"] = f"Bearer {KEY}"

    def _search(self, name, **extra):
        query = random.choices(QUERIES, WEIGHTS)[0]
        self.client.post("/api/v1/search", json={"query": query, "top_k": 10, **extra}, name=name)

    @task(6)
    def hybrid(self):
        self._search("search hybrid")

    @task(2)
    def hybrid_rerank(self):
        self._search("search hybrid+rerank", rerank=True)

    @task(1)
    def keyword(self):
        self._search("search keyword", retrieval_mode="keyword")

    @task(1)
    def semantic(self):
        self._search("search semantic", retrieval_mode="semantic")

# StreamSearch

**Real-time hybrid retrieval for data that keeps changing.** Events flow in from GitHub and RSS, two workers keep keyword
and vector indexes in step with them, and permission-aware search is served to REST clients, a Python SDK, an MCP server
and a tool-calling LLM agent.

It runs on a laptop with no Docker, database server or admin rights (SQLite). The same code also runs on
**PostgreSQL, Kafka/Redpanda, OpenSearch and Redis**, chosen by environment variables
([alternative stack](docs/alternative-stack.md)).

```mermaid
flowchart LR
  SRC[GitHub / RSS connectors] -->|events| API[FastAPI<br/>auth · search · admin]
  API -->|raw-events| LOG[(event log)]
  LOG --> PROC[Processor] -->|normalised-events| LOG
  LOG --> IDX[Indexer<br/>batched embeddings] --> INDEX[(keyword + vector index)]
  API --> INDEX
  API --> RR[cross-encoder rerank]
  API --> CACHE[(query cache)]
  SDK[Python SDK] --> API
  MCP[MCP server] --> SDK
  AGENT[Groq agent] --> SDK
```

## Why it exists
Most retrieval demos index a folder of files once. Real systems have records that change and disappear, duplicate and
out-of-order events, several tenants with different permissions, workers that crash, and users who want answers in
milliseconds. StreamSearch is built to show how those cases are handled, and measures each one.

## What it does
| Area | Capability |
|---|---|
| Ingestion | GitHub issues/PRs and RSS/Atom connectors with checkpoints; idempotent, versioned upserts and deletes; invalid events quarantined |
| Pipeline | Offset-tracked event log, retries at 1/2/4/8 s, dead-letter topic, replay, resume after a crash |
| Search | BM25 and vector retrieval, Reciprocal Rank Fusion, optional cross-encoder rerank, optional recency blend, source and date filters |
| Security | API keys (stored hashed), four roles, tenant isolation, user and group document ACLs, audit log, rate limiting, fail-closed on database loss |
| Performance | Query cache invalidated by data and permission changes, cached vector matrix, bounded reranker concurrency |
| Observability | Prometheus metrics, per-stage timings in every response, OpenTelemetry spans, HTML dashboard |
| Integrations | Python SDK, MCP server (4 tools), Groq tool-calling research agent |
| Evaluation | Recall@10, MRR, nDCG@10 harness, golden-query builder, Locust load profile, fault-injection tests, recovery demo |

## How it works
1. **Ingest.** A client posts events. The server sets the tenant from the API key and validates each event. A document's
   id is a hash of tenant, source and record id; an event that is not newer than the stored version is ignored, which makes
   duplicates and reordering harmless.
2. **Process.** The processor cleans text, hashes content, attaches the permission principals and publishes a normalised event.
   Its effects and its offset commit happen in one transaction.
3. **Index.** The indexer embeds only events that change the index, in batches, and writes the keyword and vector entries.
   Replaying events that are already indexed costs lookups, not model calls.
4. **Search.** BM25 and vector candidates are fused with RRF. The database, not the index, decides what the caller may see
   (status, ACL, filters), so a revoked permission applies on the very next request.
5. **Serve.** Results come from REST, the SDK, MCP tools or the agent, all through the same permission checks.

Details: [architecture](docs/architecture.md) · [security](docs/security.md) · [API](docs/api.md).

## Results
Measured on one CPU-only laptop (Core i5-7200U, 4 threads, 15.5 GB). Full tables and caveats:
[docs/benchmarking.md](docs/benchmarking.md).

| | |
|---|---|
| Retrieval quality, 120 queries on real data | MRR: BM25 0.73, vector 0.72, **hybrid 0.80**, hybrid + rerank **0.88** |
| Hybrid search latency | p50 97 ms, p95 142 ms |
| Event to searchable | p50 0.6 s, p95 1.1 s |
| 100 concurrent users, cache on | 47 req/s, p95 280 ms, no failures |
| Failure recovery demo, fault tests, test suite | 13/13, 8/8, 116 tests (SQLite and PostgreSQL) |

Not met, and why: rerank latency (519 ms p50 at the chosen setting), p99 under load with reranking, uncached throughput on
this hardware (about 15 req/s), and corpus size (about 21,000 synthetic documents, not 100,000). A load test also found
and fixed a real connection-pool bug; the story is in the benchmark doc.

## Quick start (no Docker, no admin rights)
```bash
uv venv --python 3.12 && source .venv/bin/activate
uv pip install torch --index-url https://download.pytorch.org/whl/cpu
uv pip install -e ".[dev,ml,agent,obs,bench,connectors]"
pytest                                                              # offline

python -m streamsearch.admin create-tenant demo "Demo" you@example.com    # prints an API key once
uvicorn streamsearch.api.main:create_app --factory                        # terminal 1
python -m streamsearch.workers.processor                                  # terminal 2
python -m streamsearch.workers.indexer                                    # terminal 3 (downloads the model once)
```
Then, in a fourth terminal:
```bash
export STREAMSEARCH_API_KEY=ss_...
python scripts/ingest_sources.py --github pgbouncer/pgbouncer --rss "https://hnrss.org/newest?q=postgresql"
python scripts/search.py "why do my connections never come back?" --rerank
```
Offline mode without model downloads: `EMBEDDER=hash RERANKER=overlap` on the API and the indexer.
More: [docs/setup.md](docs/setup.md), [docs/RUNBOOK.md](docs/RUNBOOK.md).

## Using it
**REST**
```bash
curl -s localhost:8000/api/v1/search -H "Authorization: Bearer $STREAMSEARCH_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"query": "connection pool exhaustion", "top_k": 5, "rerank": true, "filters": {"source": ["github"]}}'
```
**Python SDK**
```python
from streamsearch.sdk import StreamSearch
client = StreamSearch(api_key="ss_...", base_url="http://localhost:8000")
for hit in client.search("connection pool exhaustion", top_k=5):
    print(hit.title, hit.url)
```
**MCP** (tools: `search_documents`, `get_document`, `get_source_status`, `search_latest_updates`):
`python -m streamsearch.mcp_server`, or see `scripts/mcp_demo.py`.
**Agent:** `GROQ_API_KEY=... python scripts/ask.py "What are the latest PostgreSQL pooling problems?"`
**Dashboard:** `http://localhost:8000/dashboard` (paste an admin key). **Metrics:** `/metrics`.

## Configuration
| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | `sqlite:///streamsearch.db` | SQLite file or `postgresql://...` |
| `BROKER` | `sqlite` | `kafka` for Kafka or Redpanda |
| `INDEX_BACKEND` | `sql` | `opensearch` for OpenSearch |
| `CACHE_BACKEND` | `memory` | `redis` for the cache and rate limiter |
| `EMBEDDER` / `RERANKER` | `minilm` | `hash` / `overlap` for offline runs |
| `RERANK_POOL` / `RERANK_MAX_CHARS` | `10` / `400` | Reranker cost, see the trade-off table in the benchmark doc |
| `RERANK_CONCURRENCY` / `RERANK_WAIT_SECONDS` | `2` / `2.0` | Concurrent reranks, then fall back to RRF order |
| `RATE_LIMIT_PER_MIN` | `300` | Per API key, `0` disables |
| `CACHE_TTL_SECONDS` | `60` | `0` disables the cache |
| `GROQ_API_KEY` / `GROQ_MODEL` | none / `openai/gpt-oss-20b` | Agent |
| `GITHUB_TOKEN` | none | Raises the connector's rate limit |

Everything is listed in `.env.example`.

## Two ways to run it
| | Default | Production-style |
|---|---|---|
| Database | SQLite | PostgreSQL |
| Event transport | SQLite log | Kafka or Redpanda |
| Search | FTS5 + in-memory vectors | OpenSearch (BM25 + k-NN) |
| Cache and limits | in process | Redis |
| Packaging | virtualenv | `deploy/alt-stack/compose.yaml` with Prometheus and Grafana |
| Verified | full suite, load tests, demos | PostgreSQL and Redis against real servers; Kafka and OpenSearch against fakes; compose never started |

Read [docs/alternative-stack.md](docs/alternative-stack.md) before relying on the right-hand column.

## Testing
`pytest -q` runs 116 offline tests: ingestion, workers, search, security, caching, connectors, evaluation metrics, fault
injection, and the Kafka, OpenSearch and Redis backends. `TEST_BACKEND=postgres pytest -q` runs the same suite on PostgreSQL.
`python scripts/demo_recovery.py`, `scripts/demo_permissions.py` and `scripts/measure_freshness.py` exercise a running stack.

## Repository layout
```
src/streamsearch/   api, workers, broker, retrieval, hybrid, security, cache, connectors, sdk, mcp_server, agent,
                    kafka_broker, opensearch_index, redis_backend
scripts/            ingest, seed, search, evaluate, golden queries, demos, load summary
benchmarks/         load profile, golden queries, results
deploy/alt-stack/   compose file, Prometheus config, Grafana dashboard
tests/              unit, integration, security, fault injection, backend tests
docs/               architecture, API, security, benchmarks, setup, deployment, alternative stack, demo script
```

## Limitations
- The default build is one node: SQLite allows one writer, and vector search scores every vector of a tenant in memory.
- PostgreSQL full-text ranking is not BM25. Kafka and OpenSearch support has not met a real cluster. Docker files are unrun.
- Golden queries are LLM-drafted with one labelled answer each, so Precision@10 is uninformative and small differences are noise.
- Not implemented: Stack Exchange and Wikimedia connectors, the GitHub webhook receiver, document version history, group member removal, API key expiry.
- `/metrics` and `/dashboard` are unauthenticated and there is no TLS: put it behind a reverse proxy.
- No compliance or certification claims. No license file is included; add one before inviting reuse.

## Troubleshooting
| Symptom | Cause |
|---|---|
| `401 invalid credentials` | Wrong or placeholder key |
| Search empty after ingest | Workers not running, or lag above 0 (`/api/v1/ingest/status`) |
| Semantic results look random | API and indexer use different `EMBEDDER` values |
| Many 500s under load | Old code without the connection-pool fix |
| `uvicorn: command not found` | Virtualenv not activated in that terminal |

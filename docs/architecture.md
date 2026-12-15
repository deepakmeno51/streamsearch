# Architecture

StreamSearch ingests changing records, keeps keyword and vector indexes in step with them, and serves permission-aware
hybrid search to REST clients, a Python SDK, an MCP server and an LLM agent.

```mermaid
flowchart LR
  SRC[GitHub / RSS connectors<br/>synthetic generators] -->|POST /ingest/events| API
  API[FastAPI<br/>auth, roles, search, admin] -->|raw-events| LOG[(SQLite event log<br/>topics + consumer offsets)]
  LOG --> PROC[Processor worker<br/>clean, version, enrich]
  PROC -->|normalised-events, deletion-events| LOG
  LOG --> IDX[Indexer worker<br/>batch embeddings]
  IDX --> FTS[(FTS5 BM25 index)]
  IDX --> VEC[(vector blobs)]
  API --> FTS
  API --> VEC
  API --> RR[cross-encoder reranker]
  API --> CACHE[query cache]
  MCP[MCP server] --> SDK[Python SDK] --> API
  AGENT[Groq tool-calling agent] --> SDK
```

## Components
| Component | Module | Role |
|---|---|---|
| API | `api/main.py` | Auth, roles, ingest, search, permissions, metrics, dashboard |
| Event log | `broker.py` | Topics, consumer offsets, replay, lag. Kafka semantics on SQLite |
| Processor | `workers/processor.py` | raw-events to normalised-events, retries 1/2/4/8 s, dead-letter |
| Indexer | `workers/indexer.py` | Batched embeddings, FTS5 and vector upserts, deletes |
| Retrieval | `retrieval.py`, `hybrid.py`, `fusion.py`, `rerank.py` | BM25, vector, RRF, rerank, recency |
| Security | `security.py` | API keys, roles, principals, rate limit, audit |
| Cache | `cache.py` | TTL/LRU result cache with per-tenant generations |
| Connectors | `connectors/` | GitHub issues and PRs, RSS and Atom |
| Integrations | `sdk.py`, `tools.py`, `mcp_server.py`, `agent.py` | SDK, shared tool definitions, MCP, Groq agent |

## Event flow
1. A client posts events. The server sets the tenant from the API key and validates each event with Pydantic.
2. The document id is `sha256(tenant | source | record)`. An event whose `version` is not newer than the stored one is
   ignored, which makes duplicate and out-of-order delivery safe. Invalid events go to `failed-events`.
3. The processor strips HTML, hashes content, assigns `allowed_principals`, and publishes to `normalised-events`
   (or `deletion-events`). Its effects and its offset commit share one transaction.
4. The indexer embeds only events that would change the index, writes FTS5 and vector rows, and bumps the tenant's
   cache generation. Replaying already-indexed events costs lookups, not inference.
5. Deletes hide a document at once (status check in every query) and leave the indexes when the indexer catches up.

## Retrieval pipeline
BM25 (top 50) and vector search (top 50) run separately. Reciprocal Rank Fusion (k = 60) merges them. An optional
cross-encoder reorders the top `RERANK_POOL` (default 10) candidates using `RERANK_MAX_CHARS` (default 400) of text each.
An optional recency blend (weight 0 to 0.5) is applied last. The scoring contract is in the `hybrid.py` docstring: scores
are comparable only inside one response.

Vector search scores every vector of the tenant (a cached matrix, rebuilt when the tenant's data changes), then checks
only the best candidates against the database for status, ACL, source and date filters, widening the window until
`top_k` allowed results exist. The database, not the index, is the authority on who may see what.

## Consistency
Indexing is asynchronous, so an accepted update is not yet searchable. `/ingest/status` exposes consumer lag, and
`scripts/measure_freshness.py` measures event-to-searchable latency. The four-state lifecycle in the original spec
(received, processed, indexed, searchable) is not exposed per document: the job table records processing and indexing
outcomes by event offset (`/ingest/jobs/{offset}`).

## Reliability
| Failure | Behaviour | Evidence |
|---|---|---|
| Worker killed mid-batch | Resumes from committed offset, no duplicates | `test_faults.py` (processor, indexer) |
| Duplicate or out-of-order events | Ignored by version check | `test_ingest.py`, `test_faults.py` |
| Embedding service down | Retries 1/2/4/8 s, dead-letter, replay recovers | `test_faults.py`, `test_worker.py` |
| Vector search fails | Keyword results, `degraded: semantic_unavailable` | `test_hybrid.py` |
| Reranker fails | RRF order, `degraded: rerank_unavailable` | `test_hybrid.py` |
| Reranker busy | RRF order after 2 s, `degraded: rerank_busy` | implemented, exercised by load tests only |
| Cache fails | Bypassed | `test_faults.py` |
| Database down | 503, nothing served (fail closed) | `test_faults.py` |
| LLM down | Plain retrieval, `degraded: llm_unavailable` | `test_sdk_agent.py` |
| GitHub rate limit | Reported, checkpoint kept | `test_connectors.py` |
| Indexer stopped during ingest | Backlog grows, catches up on restart | `scripts/demo_recovery.py` (13/13) |

## Choices that differ from the original spec
The spec's stack (Kafka, PostgreSQL, OpenSearch, Redis, Docker) is also implemented as switchable backends: see
[alternative-stack.md](alternative-stack.md) for what is verified and what is not.

| Spec | Built | Why |
|---|---|---|
| Redpanda or Kafka | SQLite event log with offsets, retries, dead-letter, replay | No admin rights or Docker on the dev machine |
| OpenSearch | SQLite FTS5 (BM25) plus numpy cosine over stored vectors | Same |
| PostgreSQL | SQLite (SQLAlchemy models, WAL mode) | Same |
| Redis | In-process cache | Same |
| Grafana | Prometheus `/metrics` plus a small HTML dashboard | Same |
| OpenTelemetry collector | Spans to the console (`OTEL_TRACES=console`) and per-stage timings in every response | Same |

Moving to the spec's stack means replacing `broker.py` (Kafka client), the index writes in `indexer.py` and the two
search functions in `retrieval.py`; the API, security model, fusion and evaluation code stay as they are.
